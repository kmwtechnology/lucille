package com.kmwllc.lucille.stage;

import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Stage;
import com.kmwllc.lucille.core.StageException;
import java.util.List;
import java.util.Map;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ChunkTextTest {

  private StageFactory factory = StageFactory.of(ChunkText.class);

  @Test
  public void childrenInformation() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testSentenceChunk.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is a sentence. This is the second sentence. This is the third sentence.");

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);

    assertEquals("id-chunk-1", child1.getString("id"));
    assertEquals("id-chunk-2", child2.getString("id"));
    assertEquals("id-chunk-3", child3.getString("id"));

    assertEquals(Integer.valueOf(1), child1.getInt("chunk_number"));
    assertEquals(Integer.valueOf(2), child2.getInt("chunk_number"));
    assertEquals(Integer.valueOf(3), child3.getInt("chunk_number"));

    assertEquals(Integer.valueOf(3), child1.getInt("total_chunks"));
    assertEquals(Integer.valueOf(3), child2.getInt("total_chunks"));
    assertEquals(Integer.valueOf(3), child3.getInt("total_chunks"));

    assertEquals(Integer.valueOf(19), child1.getInt("length"));
    assertEquals(Integer.valueOf(28), child2.getInt("length"));
    assertEquals(Integer.valueOf(27), child3.getInt("length"));

    assertEquals(Integer.valueOf(0), child1.getInt("offset"));
    assertEquals(Integer.valueOf(19), child2.getInt("offset"));
    assertEquals(Integer.valueOf(47), child3.getInt("offset"));
  }

  @Test
  public void testCleanChunks() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testCleanChunk.conf");
    stage.start();
    Document doc = Document.create("id");
    doc.setField("text", "This is\na sentence.   \n\n This is the second sentence. This is the \nthird sentence.     ");
    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    assertEquals("This is a sentence.", child1.getString("text"));
    assertEquals("This is the second sentence.", child2.getString("text"));
    assertEquals("This is the third sentence.", child3.getString("text"));
  }

  @Test
  public void testSentenceChunking() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testSentenceChunk.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is a sentence. This is the second sentence. This is the third sentence.");

    stage.processDocument(doc);

    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);

    assertEquals("This is a sentence.", child1.getString("text"));
    assertEquals("This is the second sentence.", child2.getString("text"));
    assertEquals("This is the third sentence.", child3.getString("text"));
  }

  @Test
  public void testFixedChunking() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testFixedChunk.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is the\nfirst paragraph.\n\nThis is the second paragraph");

    stage.processDocument(doc);

    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);

    assertEquals("This is the\nfir", child1.getString("text"));
    assertEquals("st paragraph.\n\n", child2.getString("text"));
    assertEquals("This is the sec", child3.getString("text"));
    assertEquals("ond paragraph", child4.getString("text"));
    assertEquals(15, child1.getString("text").length());
    assertEquals(15, child2.getString("text").length());
    assertEquals(15, child3.getString("text").length());
    // remainder of the content is lesser than the character limit
    assertEquals(13, child4.getString("text").length());
  }

  @Test
  public void testParagraphChunking() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testParagraphChunk.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is the first\nparagraph of the document.\n\n This is the second paragraph of the document."
        + "\n \nThis is the third paragraph of the document. \n \n This is the fourth paragraph of the document.");

    stage.processDocument(doc);

    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);

    assertEquals("This is the first\nparagraph of the document.", child1.getString("text"));
    assertEquals("This is the second paragraph of the document.", child2.getString("text"));
    assertEquals("This is the third paragraph of the document.", child3.getString("text"));
    assertEquals("This is the fourth paragraph of the document.", child4.getString("text"));
  }

  @Test
  public void testRegexChunking() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testRegexChunk.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is the first sentence, with a comma. This is the second sentence, with another comma");

    stage.processDocument(doc);

    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);

    assertEquals("This is the first sentence", child1.getString("text"));
    assertEquals(" with a comma. This is the second sentence", child2.getString("text"));
    assertEquals(" with another comma", child3.getString("text"));
  }

  @Test
  public void testCharacterLimit() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testCharacterLimit.conf");
    stage.start();

    Document doc = Document.create("id");
    doc.setField("text", "This is a sentence. This is a sentence so long that it passes the character limit.");

    stage.processDocument(doc);

    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);

    assertEquals("This is a sentence.", child1.getString("text"));
    assertEquals("This is a sentence so long that it passe", child2.getString("text"));
  }

  @Test
  public void testMerging() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerging.conf");
    stage.start();
    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway."
        + " Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);

    assertEquals("The sun is bright. The sky is clear. Birds are singing.", child1.getString("text"));
    assertEquals("A dog barks. Children play. Trees sway.", child2.getString("text"));
    assertEquals("Leaves rustle. A car drives by. The breeze is cool.", child3.getString("text"));
    assertEquals("Flowers bloom. A cat sleeps. The clock ticks.", child4.getString("text"));
    assertEquals("The phone rings.", child5.getString("text"));
  }

  @Test
  public void testMerging2() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerging.conf");
    stage.start();
    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    // merging is set to 3, but only expected to merge the only 2 sentences into 1
    assertEquals("The sun is bright. The sky is clear.", child1.getString("text"));
  }

  @Test
  public void testFilterByAppend() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testFilterByAppend.conf");
    stage.start();
    Document doc = Document.create("id");

    String sampleText = "The sun is bright. 3.\n The phone rings.";
    doc.setField("text", sampleText);
    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    assertEquals("The sun is bright.", child1.getString("text"));
    assertEquals("3. The phone rings.", child2.getString("text"));
  }

  @Test
  public void testFilterByAppendLastChunk() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testFilterByAppend.conf");
    stage.start();
    Document doc = Document.create("id");

    String sampleText = "The sun is bright. The phone rings. 3. \n";
    doc.setField("text", sampleText);
    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    assertEquals("The sun is bright.", child1.getString("text"));
    assertEquals("The phone rings. 3.", child2.getString("text"));
  }

  @Test
  public void testFilterByAppendWarn() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testFilterByAppendWarn.conf");
    stage.start();
    Document doc = Document.create("id");

    String sampleText = "The sun is bright. The phone rings. The trees sway.";
    doc.setField("text", sampleText);
    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    assertEquals("The sun is bright. The phone rings. The trees sway.", child1.getString("text"));
  }

  @Test
  public void testPreMergeTruncate() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testPreMergeTruncate.conf");
    stage.start();


    Document doc = Document.create("id");

    String sampleText = "This is the first sentence. This sentence is too long and will be truncated before merging. "
        + "This is the other sentence.";

    doc.setField("text", sampleText);
    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    assertEquals("This is the first sentence. This sentence is too long and This is the other sentence.", child1.getString("text"));
  }

  @Test
  public void testOverlapPercentage20() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testOverlapPercentage20.conf");
    stage.start();
    Document doc = Document.create("id");
    String sampleText = "The sun is bright, The sky is clear. Birds are singing, a dog barks, children play. Trees sway,"
        + " leaves rustle, a car drives by. The breeze is cool, flowers bloom, a cat sleeps. The clock ticks, the phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();
    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);

    assertEquals("The sun is bright, The sky is clear. Birds a", child1.getString("text"));
    assertEquals("is clear. Birds are singing, a dog barks, children play. Trees swa", child2.getString("text"));
    assertEquals("en play. Trees sway, leaves rustle, a car drives by. The bree", child3.getString("text"));
    assertEquals("rives by. The breeze is cool, flowers bloom, a cat sleeps. The clock", child4.getString("text"));
    assertEquals("leeps. The clock ticks, the phone rings.", child5.getString("text"));
  }


  @Test
  public void testMerge3OverlapPercentage20() throws StageException {
    // chunk size 3, overlap 20 percent
    Stage stage = factory.get("ChunkTextTest/testMerge3OverlapPercentage20.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway."
        + " Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);

    assertEquals("The sun is bright. The sky is clear. Birds are singing. A dog barks", child1.getString("text"));
    assertEquals("inging. A dog barks. Children play. Trees sway. Leaves", child2.getString("text"));
    assertEquals("rees sway. Leaves rustle. A car drives by. The breeze is cool. Flowers bl", child3.getString("text"));
    assertEquals("is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone", child4.getString("text"));
    assertEquals("ks. The phone rings.", child5.getString("text"));
  }

  @Test
  public void testMerge2Overlap1() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerge2Overlap1.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);

    assertEquals("The sun is bright. The sky is clear.", child1.getString("text"));
    assertEquals("The sky is clear. Birds are singing.", child2.getString("text"));
    assertEquals("Birds are singing. A dog barks.", child3.getString("text"));
    assertEquals("A dog barks. Children play.", child4.getString("text"));
    assertEquals("Children play. Trees sway.", child5.getString("text"));
  }

  @Test
  public void testMerge3Overlap1() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerge3Overlap1.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);

    assertEquals("The sun is bright. The sky is clear. Birds are singing.", child1.getString("text"));
    assertEquals("Birds are singing. A dog barks. Children play.", child2.getString("text"));
    assertEquals("Children play. Trees sway.", child3.getString("text"));
  }

  @Test
  public void testMerge4Overlap2() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerge4Overlap2.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway."
        + " Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);
    Document child6 = childrenDocs.get(5);

    assertEquals("The sun is bright. The sky is clear. Birds are singing. A dog barks.", child1.getString("text"));
    assertEquals("Birds are singing. A dog barks. Children play. Trees sway.", child2.getString("text"));
    assertEquals("Children play. Trees sway. Leaves rustle. A car drives by.", child3.getString("text"));
    assertEquals("Leaves rustle. A car drives by. The breeze is cool. Flowers bloom.", child4.getString("text"));
    assertEquals("The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks.", child5.getString("text"));
    assertEquals("A cat sleeps. The clock ticks. The phone rings.", child6.getString("text"));
  }

  @Test
  public void testMerge5Overlap2() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerge5Overlap2.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway."
        + " Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);

    assertEquals("The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play.", child1.getString("text"));
    assertEquals("A dog barks. Children play. Trees sway. Leaves rustle. A car drives by.", child2.getString("text"));
    assertEquals("Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps.", child3.getString("text"));
    assertEquals("Flowers bloom. A cat sleeps. The clock ticks. The phone rings.", child4.getString("text"));
  }


  @Test
  public void testMerge5Overlap3() throws StageException {
    Stage stage = factory.get("ChunkTextTest/testMerge5Overlap3.conf");
    stage.start();

    Document doc = Document.create("id");
    String sampleText = "The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play. Trees sway."
        + " Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.";

    doc.setField("text", sampleText);

    stage.processDocument(doc);
    List<Document> childrenDocs = doc.getChildren();

    Document child1 = childrenDocs.get(0);
    Document child2 = childrenDocs.get(1);
    Document child3 = childrenDocs.get(2);
    Document child4 = childrenDocs.get(3);
    Document child5 = childrenDocs.get(4);

    assertEquals("The sun is bright. The sky is clear. Birds are singing. A dog barks. Children play.", child1.getString("text"));
    assertEquals("Birds are singing. A dog barks. Children play. Trees sway. Leaves rustle.", child2.getString("text"));
    assertEquals("Children play. Trees sway. Leaves rustle. A car drives by. The breeze is cool.", child3.getString("text"));
    assertEquals("Leaves rustle. A car drives by. The breeze is cool. Flowers bloom. A cat sleeps.", child4.getString("text"));
    assertEquals("The breeze is cool. Flowers bloom. A cat sleeps. The clock ticks. The phone rings.", child5.getString("text"));
  }

  @Test
  public void testInvalidConfigs() {
    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/customEmptyRegex.conf"));

    assertThrows(StageException.class,
        () -> factory.get(Map.of("source", "text", "chunkingMethod", "custom", "regex", "[unclosed")));

    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/fixedNullSplitLength.conf"));

    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/invalidCharacterLimit.conf"));

    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/invalidChunksToMerge.conf"));

    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/tooMuchOverlap.conf"));

    assertThrows(StageException.class,
        () -> factory.get("ChunkTextTest/tooMuchOverlapPercent.conf"));
  }

  @Test
  public void testOverlapCoveringAllChunksGivesOneChunk() throws StageException {
    // 3 chunks with merge 5 / overlap 4 used to throw NegativeArraySizeException; 2 with merge 3 / overlap 2 gave no chunks
    Map<String, Object> config = Map.of("source", "text", "chunkingMethod", "sentence", "chunksToMerge", 5, "chunksToOverlap", 4);
    Document doc = Document.create("doc");
    doc.setField("text", "One. Two. Three.");
    factory.get(config).processDocument(doc);
    assertEquals(List.of("One. Two. Three."), doc.getChildren().stream().map(c -> c.getString("text")).toList());

    config = Map.of("source", "text", "chunkingMethod", "sentence", "chunksToMerge", 3, "chunksToOverlap", 2);
    Document doc2 = Document.create("doc2");
    doc2.setField("text", "One. Two.");
    factory.get(config).processDocument(doc2);
    assertEquals(List.of("One. Two."), doc2.getChildren().stream().map(c -> c.getString("text")).toList());
  }

  private static Document titleAndBodyDoc() {
    Document doc = Document.create("doc1");
    doc.setField("title", "title one\n\ntitle two");
    doc.setField("body", "body one\n\nbody two\n\nbody three");
    return doc;
  }

  private static List<String> childIds(Document doc) {
    return doc.getChildren().stream().map(Document::getId).toList();
  }

  @Test
  public void testIdLabelKeepsChunksOfTwoStagesApart() throws StageException {
    Stage title = factory.get(Map.of("source", "title", "chunkingMethod", "paragraph", "idLabel", "title"));
    Stage body = factory.get(Map.of("source", "body", "chunkingMethod", "paragraph"));

    Document doc = titleAndBodyDoc();
    title.processDocument(doc);
    body.processDocument(doc);

    assertEquals(List.of("doc1-chunk-title-1", "doc1-chunk-title-2", "doc1-chunk-1", "doc1-chunk-2", "doc1-chunk-3"),
        childIds(doc));
    assertEquals(List.of("title one", "title two", "body one", "body two", "body three"),
        doc.getChildren().stream().map(c -> c.getString("text")).toList());
  }

  @Test
  public void testCollidingChunkIdsFailTheDocument() throws StageException {
    Stage title = factory.get(Map.of("source", "title", "chunkingMethod", "paragraph"));
    Stage body = factory.get(Map.of("source", "body", "chunkingMethod", "paragraph"));

    Document doc = titleAndBodyDoc();
    title.processDocument(doc);
    StageException e = assertThrows(StageException.class, () -> body.processDocument(doc));

    assertTrue(e.getMessage(), e.getMessage().contains("doc1-chunk-1"));
    assertTrue(e.getMessage(), e.getMessage().contains("idLabel"));
    assertEquals(List.of("doc1-chunk-1", "doc1-chunk-2"), childIds(doc));
  }

  @Test
  public void testCollidingChunkIdsFailWhenDestDiffers() throws StageException {
    Stage title = factory.get(Map.of("source", "title", "chunkingMethod", "paragraph", "dest", "title_chunk"));
    Stage body = factory.get(Map.of("source", "body", "chunkingMethod", "paragraph", "dest", "body_chunk"));

    Document doc = titleAndBodyDoc();
    title.processDocument(doc);
    assertThrows(StageException.class, () -> body.processDocument(doc));
  }

  // a document that fails after it was chunked is saved with its chunks attached, and may be replayed through the pipeline
  @Test
  public void testRechunkingAReplayedDocumentKeepsItsChunks() throws Exception {
    Stage body = factory.get(Map.of("source", "body", "chunkingMethod", "paragraph"));

    Document doc = titleAndBodyDoc();
    body.processDocument(doc);
    Document replayed = Document.createFromJson(doc.toString());
    body.processDocument(replayed);

    assertEquals(doc.getChildren(), replayed.getChildren());
    assertEquals(3, replayed.getChildren().size());
  }

  @Test
  public void testUnrelatedChildrenDoNotCollide() throws StageException {
    Stage body = factory.get(Map.of("source", "body", "chunkingMethod", "paragraph"));

    Document doc = titleAndBodyDoc();
    doc.addChild(Document.create("doc1_0"));
    body.processDocument(doc);

    assertEquals(List.of("doc1_0", "doc1-chunk-1", "doc1-chunk-2", "doc1-chunk-3"), childIds(doc));
  }

  @Test
  public void testBlankIdLabelIsRejected() {
    assertThrows(StageException.class, () -> factory.get(Map.of("source", "body", "idLabel", " ")));
  }
}
