package com.kmwllc.lucille.core.filehandler;

import java.io.IOException;
import java.io.Reader;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Pattern;
import org.apache.commons.io.input.CountingInputStream;

/**
 * The characters that the XML parser reads, which also keep the text of the record being read.
 * <p>
 * For the parser, this reader:
 * <ul>
 *   <li>drops a leading byte order mark, which is not part of the document;</li>
 *   <li>turns each line ending (CRLF, CR or LF) into one LF. A lone CR makes the parser's column numbers one lower on
 *   the lines that follow it, so the parser never sees one.</li>
 * </ul>
 * <p>
 * For the handler, it keeps the file's characters, as they are in the file, from the start of the current record on, and
 * records where each line starts in them. The handler finds a record's start and end with the parser's Locator, which
 * gives a line and column just after each tag. Records are cut from characters rather than bytes, so they are correct in
 * any encoding, and keep their line endings.
 * <p>
 * The size limit counts the bytes read from the file since the current record started, including bytes read ahead.
 */
class RecordingReader extends Reader {

  private static final char BYTE_ORDER_MARK = '﻿';

  private static final Pattern XML_11_DECLARATION = Pattern.compile("<\\?xml\\s+version\\s*=\\s*[\"']1\\.1[\"']");

  private final Reader in;
  private final CountingInputStream bytes;
  // 0 means no limit
  private final int maxRecordBytes;

  // the file's characters, from windowStart on
  private final StringBuilder window = new StringBuilder();
  // the position of window.charAt(0) among the file's characters, not counting a byte order mark
  private long windowStart = 0;

  // the position of the current record's first character, or -1 when no record is being read
  private long recordStart = -1;
  private long byteCountAtRecordStart = 0;

  // the position of the first character of each line, in order. The entry for a line is at index (line - baseLine); entries
  // before head are no longer needed, and are removed in bulk once there are enough of them.
  private final List<Long> lineStarts = new ArrayList<>();
  private int baseLine = 1;
  private int head = 0;

  private boolean started = false;
  // set after a CR, which has already ended its line: an LF that follows it is part of the same line ending
  private boolean skipLf = false;

  RecordingReader(Reader in, CountingInputStream bytes, int maxRecordBytes) {
    this.in = in;
    this.bytes = bytes;
    this.maxRecordBytes = maxRecordBytes;
    lineStarts.add(0L);
  }

  @Override
  public int read(char[] cbuf, int off, int len) throws IOException {
    if (len == 0) {
      return 0;
    }
    while (true) {
      int n = in.read(cbuf, off, len);
      checkRecordSize();
      if (n == -1) {
        return -1;
      }
      int written = consume(cbuf, off, n);
      if (written > 0) {
        return written;
      }
    }
  }

  @Override
  public void close() throws IOException {
    in.close();
  }

  private void checkRecordSize() throws IOException {
    // only a record that is in progress has a size. Content before, between and after records is not counted.
    if (recordStart >= 0 && maxRecordBytes > 0 && bytes.getByteCount() - byteCountAtRecordStart > maxRecordBytes) {
      throw new BufferLimitExceededException(maxRecordBytes);
    }
  }

  // records the n characters just read, and rewrites them in place as the parser should see them; returns how many
  private int consume(char[] cbuf, int off, int n) {
    int written = 0;
    for (int i = off; i < off + n; i++) {
      char c = cbuf[i];
      if (!started) {
        started = true;
        if (c == BYTE_ORDER_MARK) {
          continue;
        }
      }

      if (c == '\n' && skipLf) {
        // the LF of a CRLF: the line already ended at the CR, so only the start of the next line moves past this LF
        skipLf = false;
        append(c);
        lineStarts.set(lineStarts.size() - 1, position());
        continue;
      }

      skipLf = false;
      append(c);
      if (c == '\r') {
        lineStarts.add(position());
        skipLf = true;
        c = '\n';
      } else if (c == '\n') {
        lineStarts.add(position());
      }
      cbuf[off + written++] = c;
    }
    return written;
  }

  private void append(char c) {
    window.append(c);
  }

  /** The position just after the last character read from the file. */
  long position() {
    return windowStart + window.length();
  }

  /**
   * Drops the characters before the given position, when no record is in progress. The handler calls this at each
   * element outside a record, with the position of that element, since no later record can start before it. Nothing is
   * dropped while a record is being read, because the record's text is still needed.
   *
   * @param position a position from {@link #offsetOf(int, int)} that is not after the current read position
   */
  void discardContentBefore(long position) {
    if (recordStart < 0) {
      trimTo(position);
    }
  }

  /**
   * Whether the XML declaration at the start of the file declares version 1.1. Only meaningful once the parser has read the
   * declaration, which is before the handler's startDocument.
   */
  boolean declaresXmlVersion11() {
    return XML_11_DECLARATION.matcher(window).lookingAt();
  }

  /** The number of characters the reader is holding in memory. For tests. */
  int bufferedCharacters() {
    return window.length();
  }

  /**
   * Starts a record whose start tag ends at the given position. The record begins at that tag's opening '<', and anything
   * before it is discarded.
   *
   * @param afterStartTag the position just after the record's start tag, from {@link #offsetOf(int, int)}
   */
  void beginRecord(long afterStartTag) {
    // a start tag has no '<' except the one that opens it, so the nearest '<' before its end is where it begins
    int open = window.lastIndexOf("<", (int) (afterStartTag - 1 - windowStart));
    if (open < 0) {
      throw new IllegalStateException("No start tag before position " + afterStartTag);
    }
    recordStart = windowStart + open;
    trimTo(recordStart);
    byteCountAtRecordStart = bytes.getByteCount();
  }

  /**
   * Ends the current record, and returns its text exactly as it is in the file. Anything read after it is kept for the
   * next record.
   *
   * @param afterEndTag the position just after the record's end tag, from {@link #offsetOf(int, int)}
   */
  String endRecord(long afterEndTag) {
    if (recordStart < 0) {
      throw new IllegalStateException("No record is in progress");
    }
    String record = window.substring((int) (recordStart - windowStart), (int) (afterEndTag - windowStart));
    trimTo(afterEndTag);
    recordStart = -1;
    return record;
  }

  /**
   * The position in the file's characters of a line and column that the parser reported. The column is 1-based and is the
   * position of the character after a tag, so the position is the start of the line plus column - 1.
   */
  long offsetOf(int line, int column) {
    int index = line - baseLine;
    if (index < head || index >= lineStarts.size()) {
      throw new IllegalStateException("Line " + line + " is not in the record buffer");
    }
    return lineStarts.get(index) + (column - 1);
  }

  // discards the characters and lines before the position, which the parser can no longer need for the current record
  private void trimTo(long position) {
    window.delete(0, (int) (position - windowStart));
    windowStart = position;

    // a line is needed while the position is on it or after it, so drop only lines that end before the position
    while (head + 1 < lineStarts.size() && lineStarts.get(head + 1) <= position) {
      head++;
    }
    if (head >= 1024 && head * 2 >= lineStarts.size()) {
      lineStarts.subList(0, head).clear();
      baseLine += head;
      head = 0;
    }
  }

  /**
   * Thrown when more bytes have been read since the current record started than the maximum allows.
   */
  public static class BufferLimitExceededException extends IOException {

    public BufferLimitExceededException(int maxRecordBytes) {
      super("Recorded XML exceeds the maximum size of " + maxRecordBytes + " bytes.");
    }
  }
}
