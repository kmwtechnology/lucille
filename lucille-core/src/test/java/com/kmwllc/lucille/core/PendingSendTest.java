package com.kmwllc.lucille.core;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.util.List;
import org.junit.Test;

public class PendingSendTest {

  private final Document a = Document.create("a");
  private final Document b = Document.create("b");
  private final Document c = Document.create("c");

  @Test
  public void testWithDocumentsKeepsAttemptAndIsFinal() {
    PendingSend notFinal = new PendingSend(List.of(a, b), 2, false).withDocuments(List.of(b));
    assertEquals(2, notFinal.attempt());
    assertFalse(notFinal.isFinal());

    PendingSend last = new PendingSend(List.of(a, b), 3, true).withDocuments(List.of(b));
    assertEquals(3, last.attempt());
    assertTrue(last.isFinal());
  }

  @Test
  public void testWithDocumentsHoldsTheSameInstancesInBatchOrder() {
    PendingSend send = new PendingSend(List.of(a, b, c), 1, false);
    PendingSend copy = send.withDocuments(List.of(c, a));

    assertEquals(2, copy.documents().size());
    assertSame(a, copy.documents().get(0));
    assertSame(c, copy.documents().get(1));
    // the original is unchanged
    assertEquals(List.of(a, b, c), send.documents());
  }

  @Test
  public void testWithDocumentsAllowsAllOrNone() {
    PendingSend send = new PendingSend(List.of(a, b), 1, false);
    assertEquals(List.of(a, b), send.withDocuments(send.documents()).documents());
    assertEquals(List.of(), send.withDocuments(List.of()).documents());
  }

  @Test
  public void testWithDocumentsListIsUnmodifiable() {
    PendingSend copy = new PendingSend(List.of(a, b), 1, false).withDocuments(List.of(a));
    assertThrows(UnsupportedOperationException.class, () -> copy.documents().add(b));
  }

  // The Indexer matches failures to documents by instance, so an equal copy of a document is not the document.
  @Test
  public void testWithDocumentsRejectsAnEqualDocumentThatIsNotFromTheSend() {
    Document copyOfA = Document.create("a");
    assertEquals(a, copyOfA);

    PendingSend send = new PendingSend(List.of(a, b), 1, false);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> send.withDocuments(List.of(copyOfA)));
    assertTrue(e.getMessage(), e.getMessage().contains("Document a is not an instance from this send"));
  }

  // Two documents in a batch can have equal content, so this is also by instance.
  @Test
  public void testWithDocumentsTellsEqualDocumentsApart() {
    Document otherA = Document.create("a");
    PendingSend copy = new PendingSend(List.of(a, otherA), 1, false).withDocuments(List.of(otherA));
    assertEquals(1, copy.documents().size());
    assertSame(otherA, copy.documents().get(0));
  }

  @Test
  public void testWithDocumentsRejectsARepeatedDocument() {
    PendingSend send = new PendingSend(List.of(a, b), 1, false);
    IllegalArgumentException e =
        assertThrows(IllegalArgumentException.class, () -> send.withDocuments(List.of(a, b, a)));
    assertTrue(e.getMessage(), e.getMessage().contains("Document a is in the subset more than once"));
  }
}
