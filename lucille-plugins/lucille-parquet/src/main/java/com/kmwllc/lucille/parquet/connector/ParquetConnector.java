package com.kmwllc.lucille.parquet.connector;

import com.google.auto.service.AutoService;
import com.kmwllc.lucille.core.ConfigUtils;
import com.kmwllc.lucille.connector.AbstractConnector;
import com.kmwllc.lucille.core.Connector;
import com.kmwllc.lucille.core.spec.Spec;
import com.kmwllc.lucille.core.ConnectorException;
import com.kmwllc.lucille.core.Document;
import com.kmwllc.lucille.core.Publisher;
import com.kmwllc.lucille.core.spec.SpecBuilder;
import com.kmwllc.lucille.parquet.ParquetFileIterator;
import com.typesafe.config.Config;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.LocatedFileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RemoteIterator;
import org.apache.parquet.avro.AvroReadSupport;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.InputFile;

import java.net.URI;

/**
 * A connector for processing Parquet files, either locally, or on S3, and publishing Lucille documents from
 * files.
 *
 * <p> Config Parameters:
 * <ul>
 *   <li>path (String): The path to storage you want to traverse for <code>.parquet</code> files.</li>
 *   <li>idField (String): The name of a field found in the Parquet files you will process that can be used for Document IDs.
 *   Must be found in the file's schema, or an Exception will be thrown.</li>
 *   <li>fileSystemUri (String): A URI for the file system that you want to use (for your <code>path</code>).</li>
 *   <li>s3 (Map, Optional): AWS S3 credentials, with both <code>accessKeyId</code> and <code>secretAccessKey</code>
 *   (Strings). Without it, Hadoop's default S3A credential lookup applies.</li>
 *   <li>limit
 *   (Long, Optional): The maximum number of Documents to publish. Defaults to no limit.</li>
 *   <li>start (Long, Optional): The number of rows to skip from the beginning of each parquet file encountered. Defaults to skipping no rows.</li>
 * </ul>
 *
 * <b>Note:</b> If you are paginating (using start / limit), it is recommended you use individual Connectors for each Parquet file.
 */
@AutoService(Connector.class)
public class ParquetConnector extends AbstractConnector {

  private final String path;
  private final String idField;
  private final String fileSystemUri;
  private final Configuration hadoopConfig;

  // The row to start at in files. Can also think of this as a number of documents to skip (from the beginning of the file).
  private final long start;
  private final long limit;

  private long count = 0L;

  private static final Spec S3_PARENT_SPEC = SpecBuilder.withoutDefaults()
      .requiredString("accessKeyId", "secretAccessKey").build();

  public static final Spec SPEC = SpecBuilder.connector()
      .requiredString("path", "idField", "fileSystemUri")
      .optionalParent("s3", S3_PARENT_SPEC)
      .optionalNumber("limit", "start").build();

  public ParquetConnector(Config config) {
    super(config);

    this.path = config.getString("path");
    this.idField = config.getString("idField");
    this.fileSystemUri = config.getString("fileSystemUri");

    this.limit = ConfigUtils.getLongOrDefault(config, "limit", -1L);
    this.start = ConfigUtils.getLongOrDefault(config, "start", 0L);

    this.hadoopConfig = new Configuration();

    if (config.hasPath("s3")) {
      hadoopConfig.set("fs.s3a.access.key", config.getString("s3.accessKeyId"));
      hadoopConfig.set("fs.s3a.secret.key", config.getString("s3.secretAccessKey"));
      hadoopConfig.set("fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem");
      hadoopConfig.setBoolean("fs.s3a.path.style.access", true);
      hadoopConfig.setBoolean(AvroReadSupport.READ_INT96_AS_FIXED, true);
    }
  }

  private boolean limitNotReached() {
    return limit < 0 || count < limit;
  }

  @Override
  public void execute(Publisher publisher) throws ConnectorException {
    try (FileSystem fs = FileSystem.get(new URI(fileSystemUri), hadoopConfig)) {
      // Hadoop's local listFiles loads file permissions, which needs winutils.exe / hadoop.dll on Windows.
      // List local files with java.nio instead.
      if (fs instanceof LocalFileSystem) {
        for (Path file : listLocalParquetFiles(fs)) {
          if (!limitNotReached()) {
            break;
          }
          publishFile(publisher, HadoopInputFile.fromPath(file, hadoopConfig));
        }
        return;
      }

      RemoteIterator<LocatedFileStatus> statusIterator = fs.listFiles(new Path(path), true);

      while (limitNotReached() && statusIterator.hasNext()) {
        LocatedFileStatus status = statusIterator.next();
        // only processing parquet files
        if (!status.getPath().getName().endsWith("parquet")) {
          continue;
        }

        publishFile(publisher, HadoopInputFile.fromStatus(status, hadoopConfig));
      }
    } catch (Exception e) {
      throw new ConnectorException("Problem running the ParquetConnector", e);
    }
  }

  private List<Path> listLocalParquetFiles(FileSystem fs) throws IOException {
    java.nio.file.Path root = Paths.get(fs.makeQualified(new Path(path)).toUri());

    try (Stream<java.nio.file.Path> files = Files.walk(root)) {
      return files
          .filter(Files::isRegularFile)
          .filter(file -> file.getFileName().toString().endsWith("parquet"))
          .map(file -> new Path(file.toUri()))
          .toList();
    }
  }

  private void publishFile(Publisher publisher, InputFile file) throws Exception {
    ParquetFileReader reader = ParquetFileReader.open(file);
    Iterator<Document> docIterator = new ParquetFileIterator(reader, idField, start, limit - count);

    while (docIterator.hasNext()) {
      Document doc = docIterator.next();

      if (doc != null) {
        publisher.publish(doc);
        count++;
      }
    }
  }
}
