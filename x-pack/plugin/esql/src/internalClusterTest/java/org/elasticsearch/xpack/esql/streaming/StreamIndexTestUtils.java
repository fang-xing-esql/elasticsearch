/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.index.IndexNotFoundException;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Map;

import static org.elasticsearch.xpack.esql.streaming.EsqlStreamResultsIndexDescriptor.INDEX;

/**
 * What the tests of the stream delete do to the stream system index directly: they store the documents of a stream, as the writer
 * of the stream POST does, and look at what a delete left.
 */
public final class StreamIndexTestUtils {

    private StreamIndexTestUtils() {}

    /** Stores the metadata document of a stream, replacing the one that is there. */
    public static void index(Client client, StreamMetadata metadata) {
        try {
            client.index(StreamMetadataDocument.indexRequest(metadata)).actionGet();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** Stores the document of one page of a stream. Its content does not matter to a delete, so it holds no rows. */
    public static void indexPage(Client client, String streamId, int seq) {
        client.index(
            new IndexRequest(INDEX).id(EsqlStreamResultsIndexDescriptor.pageId(streamId, seq))
                .routing(streamId)
                .source(
                    Map.of(
                        EsqlStreamResultsIndexDescriptor.STREAM_ID_FIELD,
                        streamId,
                        EsqlStreamResultsIndexDescriptor.PAGE_SEQ_FIELD,
                        seq,
                        EsqlStreamResultsIndexDescriptor.PAGE_OFFSET_FIELD,
                        (long) seq,
                        EsqlStreamResultsIndexDescriptor.PAGE_SIZE_FIELD,
                        1
                    )
                )
        ).actionGet();
    }

    /** The stored metadata of a stream, or {@code null} when there is none, which includes that the index does not exist. */
    public static StreamMetadata metadata(Client client, String streamId) {
        GetResponse response = get(client, streamId, streamId);
        if (response == null || response.isExists() == false) {
            return null;
        }
        try {
            return StreamMetadataDocument.fromSource(response.getSourceAsMap());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    public static boolean pageExists(Client client, String streamId, int seq) {
        GetResponse response = get(client, streamId, EsqlStreamResultsIndexDescriptor.pageId(streamId, seq));
        return response != null && response.isExists();
    }

    /** Removes the metadata document of a stream, as another delete of the stream would. */
    public static void removeMetadata(Client client, String streamId) {
        client.delete(new DeleteRequest(INDEX).id(streamId).routing(streamId)).actionGet();
    }

    private static GetResponse get(Client client, String streamId, String documentId) {
        try {
            return client.prepareGet(INDEX, documentId).setRouting(streamId).get();
        } catch (Exception e) {
            if (ExceptionsHelper.unwrapCause(e) instanceof IndexNotFoundException) {
                return null;
            }
            throw e;
        }
    }
}
