package com.kmwllc.lucille.core.filehandler;

import static org.junit.Assert.assertEquals;

import java.io.IOException;
import java.io.InputStream;
import java.io.Reader;
import java.io.StringReader;
import org.apache.commons.io.input.CountingInputStream;
import org.junit.Test;

public class RecordingReaderTest {

  @Test
  public void testCarriageReturnAndLineFeedSplitAcrossReads() throws IOException {
    // the CR is the last character of one read and its LF is the first of the next: still one line ending
    Reader pieces = new PieceReader("<list>\r", "\n<item/>\r\n</list>");
    RecordingReader reader = new RecordingReader(pieces, new CountingInputStream(InputStream.nullInputStream()), 0);

    StringBuilder text = new StringBuilder();
    char[] buffer = new char[64];
    int n;
    while ((n = reader.read(buffer, 0, buffer.length)) != -1) {
      text.append(buffer, 0, n);
    }

    // each line ending becomes one LF for the parser
    assertEquals("<list>\n<item/>\n</list>", text.toString());
    // line 2 starts after the whole first CRLF, which is 8 characters in the file
    assertEquals(8, reader.offsetOf(2, 1));
  }

  @Test
  public void testDiscardContentBeforeDropsContentOutsideRecords() throws IOException {
    String text = "<list>" + "<x>abcdefgh</x>\n".repeat(5000) + "</list>";
    RecordingReader reader = new RecordingReader(new StringReader(text), new CountingInputStream(InputStream.nullInputStream()), 0);

    char[] buffer = new char[64];
    int n;
    while ((n = reader.read(buffer, 0, buffer.length)) != -1) {
      reader.discardContentBefore(reader.position());
      assertEquals(0, reader.bufferedCharacters());
    }
    assertEquals(text.length(), reader.position());
  }

  @Test
  public void testDiscardContentBeforeKeepsRecordInProgress() throws IOException {
    RecordingReader reader = new RecordingReader(new StringReader("<list><item>abc</item></list>"),
        new CountingInputStream(InputStream.nullInputStream()), 0);
    char[] buffer = new char[64];
    reader.read(buffer, 0, buffer.length);

    // the record's start tag ends at 12 and its end tag at 22; discarding while it is in progress must keep its text
    reader.beginRecord(reader.offsetOf(1, 13));
    reader.discardContentBefore(reader.position());
    assertEquals("<item>abc</item>", reader.endRecord(reader.offsetOf(1, 23)));
  }

  /** Returns one of the given pieces per read, so that a test controls where each read ends. */
  private static class PieceReader extends Reader {

    private final String[] pieces;
    private int next = 0;

    PieceReader(String... pieces) {
      this.pieces = pieces;
    }

    @Override
    public int read(char[] cbuf, int off, int len) {
      if (next == pieces.length) {
        return -1;
      }
      String piece = pieces[next++];
      if (piece.length() > len) {
        throw new IllegalArgumentException("buffer too small for the piece");
      }
      piece.getChars(0, piece.length(), cbuf, off);
      return piece.length();
    }

    @Override
    public void close() {
    }
  }
}
