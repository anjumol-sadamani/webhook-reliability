package com.webhook_reliability.history;

import java.util.List;

/**
 * A page of results. nextCursor is null on the last page; otherwise pass it as the
 * `cursor` query parameter to fetch the following page.
 */
public record PageResponse<T>(List<T> items, String nextCursor) {}
