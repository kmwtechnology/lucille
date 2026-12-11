package com.kmwllc.lucille.stage;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import com.kmwllc.lucille.core.UpdateMode;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.typesafe.config.Config;
import io.github.ollama4j.OllamaAPI;
import io.github.ollama4j.models.chat.OllamaChatMessageRole;
import io.github.ollama4j.models.chat.OllamaChatRequest;
import io.github.ollama4j.models.chat.OllamaChatRequestBuilder;
import io.github.ollama4j.models.chat.OllamaChatResult;
import java.util.Iterator;
import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * A stage for sending a Document to an LLM for general enrichment via the use of a system prompt, with particular support for
 * JSON-based responses.
 * <p>
 * To use the stage, you'll specify some Ollama Server config (hostUrl, modelName) and a systemPrompt, detailing to the LLM of your
 * choice what you would like it to do with the document you provide. (For example, ask it to extract all the person names in the Document,
 * or to provide a brief summary, etc.) If your system prompt has the LLM output JSON, the fields in that JSON will be integrated into
 * the Lucille Document. If not, and requireJson is set to false, the LLM's response will be placed into the "ollamaResponse" field.
 * Fields will be updated in accordance with the given updateMode, defaulting to overwriting any existing fields if they are present
 * on both the Document and the LLM's response.
 * <p>
 * It is recommended that you instruct your LLM to output JSON, for two primary reasons:
 *   <br> 1. Many LLMs tend to respond better to system prompts involving JSON.
 *   <br> 2. Lucille can automatically add the fields from the response to your Document.
 * <p>
 * Config Parameters -
 * <ul>
 *   <li>hostUrl (String) : A URL to your ollama server.</li>
 *   <li>modelName (String) : The name of the model you want to communicate with. See https://ollama.ai/library for available models/
 *   the appropriate names to use.</li>
 *   <li>timeoutSecs (Long, Optional) : How long you want to wait for a request to be processed before failing. Passed directly to Ollama.
 *   Uses Ollama's default of 10 seconds when not specified. You may want to increase the timeout if your Lucille Configuration
 *   uses multiple Worker threads (and you are working with Ollama locally).</li>
 *   <li>systemPrompt (String, Optional) : The system prompt you want to provide to your LLM. Defaults to using no system prompt,
 *   as you may be using a model created from a Modelfile with a System Prompt already specified. <p><b>Note:</b> It is recommended
 *   that you instruct your LLM to format its output as a JSON object, even if you are only asking for a single piece of information (like a summary).</li>
 *   <li>fields (list of Strings, Optional) : The fields in the document you want to be sent to the LLM. If the list is empty or not specified,
 *   defaults to sending the entire Document to the LLM for enriching.</li>
 *   <li>requireJson (Boolean, Optional) : Whether you are requiring and expecting the LLM to output a JSON-only response. When true,
 *   Lucille will throw an Exception upon receiving a non-JSON response from the LLM. When false, Lucille will place the response's
 *   raw contents into the "ollamaResponse" field. Additionally, when set to true, your Ollama chat request will have <code>format: "json"</code>
 *   to prevent errors with Markdown formatting. Defaults to false.</li>
 *   <li>updateMode (String, Optional) : How you want Lucille to update the fields in your Document, based on what it extracts from a JSON
 *   based response. Has no effect on a textual response placed in "ollamaResponse" - that will always overwrite any existing data.
 *   Should be one of "append", "overwrite", or "skip". Defaults to overwrite.</li>
 * </ul>
 */
@AutoService(Stage.class)
public class PromptOllama extends Stage {

  public static final Spec SPEC = SpecBuilder.stage()
      .requiredString("hostUrl", "modelName")
      .optionalNumber("timeoutSecs")
      .optionalBoolean("requireJson")
      .optionalString("systemPrompt", "updateMode")
      .optionalList("fields", new TypeReference<List<String>>() {}).build();

  private static final Logger log = LoggerFactory.getLogger(PromptOllama.class);
  private static final ObjectMapper mapper = new ObjectMapper();

  private final String hostURL;
  private final String modelName;
  private final Long timeout;

  private final String systemPrompt;
  private final List<String> fields;
  private final boolean requireJSON;

  private OllamaAPI ollamaAPI;

  private final UpdateMode updateMode;

  public PromptOllama(Config config) {
    super(config);

    this.hostURL = config.getString("hostUrl");
    this.modelName = config.getString("modelName");
    this.timeout = ConfigUtils.getLongOrDefault(config, "timeoutSecs", null);

    this.systemPrompt = ConfigUtils.getStringOrDefault(config, "systemPrompt", null);
    this.fields = ConfigUtils.getOrDefault(config, "fields", List.of());
    this.requireJSON = ConfigUtils.getOrDefault(config, "requireJson", false);

    this.updateMode = UpdateMode.fromConfig(config);
  }

  @Override
  public void start() throws StageException {
    this.ollamaAPI = new OllamaAPI(hostURL);

    if (timeout != null) {
      ollamaAPI.setRequestTimeoutSeconds(timeout);
    }
  }

  @Override
  public Iterator<Document> processDocument(Document doc) throws StageException {
    // Build a fresh request for each document to avoid state issues
    OllamaChatRequest request = createRequestWithSpecifiedFields(doc);
    request.setReturnFormatJson(requireJSON);

    OllamaChatResult chatResult;
    try {
      chatResult = ollamaAPI.chat(request);
    } catch (Exception e) {
      throw new StageException("Error communicating with Ollama server.", e);
    }

    // Always try to get JSON from the response, even if requireJson is false.
    try {
      JsonNode node = mapper.readTree(chatResult.getResponseModel().getMessage().getContent());

      // Require that the response is a JSON object, not an array or scalar
      if (!node.isObject()) {
        throw new StageException("Response was not valid JSON.");
      }

      // Put all the fields from the JSON onto the Lucille Document, filtering reserved fields
      node.fieldNames().forEachRemaining(fieldName -> {
        if (!Document.RESERVED_FIELDS.contains(fieldName)) {
          doc.update(fieldName, updateMode, node.get(fieldName));
        }
      });
    } catch (JsonProcessingException | StageException e) {
      if (requireJSON) {
        throw new StageException("Error getting JSON from response (requireJson was set to true):", e);
      } else {
        log.info("Didn't get JSON from Ollama response. The response was placed into ollamaResponse instead.");
        doc.setField("ollamaResponse", chatResult.getResponseModel().getMessage().getContent());
      }
    }

    return null;
  }

  // Creates a fresh OllamaChatRequest for each document, using all fields or only the specified fields.
  private OllamaChatRequest createRequestWithSpecifiedFields(Document doc) {
    // Build a fresh request for each document
    OllamaChatRequestBuilder builder = OllamaChatRequestBuilder.getInstance(modelName);

    // Add system message if configured
    if (systemPrompt != null) {
      builder = builder.withMessage(OllamaChatMessageRole.SYSTEM, systemPrompt);
    }

    if (fields.isEmpty()) {
      // If no fields specified, default to just using the entire Document.
      return builder.withMessage(OllamaChatMessageRole.USER, doc.toString()).build();
    } else {
      ObjectNode requestNode = mapper.createObjectNode();

      for (String field : fields) {
        requestNode.set(field, doc.getJson(field));
      }

      return builder.withMessage(OllamaChatMessageRole.USER, requestNode.toString()).build();
    }
  }
}
