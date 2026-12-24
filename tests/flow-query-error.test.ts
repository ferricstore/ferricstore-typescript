import { describe, expect, it } from "vitest";
import {
  FerricStoreClient,
  FerricStoreError,
  FlowQueryError,
  formatFlowQueryErrorMessage
} from "../src/index.js";
import { tryDecodeFlowQueryError } from "../src/flow-query-response.js";
import { FakeExecutor } from "./fake-executor.js";

describe("FlowQueryError formatting and query input validation", () => {
  it("formats code, position, detail, and hint while preserving serverMessage", () => {
    const error = new FlowQueryError({
      code: "unsupported_field",
      message: "unsupported query field",
      detail: "Use a supported field.",
      hint: "See context.supported_fields.",
      position: { byte: 18, line: 1, column: 19 },
      retryable: false,
      safeToRetry: false,
      retryAfterMs: 0,
      raw: { code: "unsupported_field" }
    });

    expect(error.serverMessage).toBe("unsupported query field");
    expect(error.message).toBe(
      "unsupported query field [unsupported_field] (line 1, column 19, byte 18) " +
      "— Use a supported field. Hint: See context.supported_fields."
    );
    expect(error.message.startsWith(error.serverMessage)).toBe(true);
    expect(String(error)).toBe(`FlowQueryError: ${error.message}`);
    expect(error.stack).toContain(error.message);
  });

  it("formats optional diagnostic sections cleanly across all combinations", () => {
    expect(
      formatFlowQueryErrorMessage({
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        detail: "FROM runs collections require partition_key = @p",
        hint: "Add WHERE partition_key = @partition."
      })
    ).toBe(
      "unsupported query shape [unsupported_query_shape] " +
      "— FROM runs collections require partition_key = @p. " +
      "Hint: Add WHERE partition_key = @partition."
    );

    expect(
      formatFlowQueryErrorMessage({
        code: "unsupported_query_shape",
        message: "unsupported query shape",
        detail: "LIMIT must be an integer literal in 1..=100."
      })
    ).toBe(
      "unsupported query shape [unsupported_query_shape] " +
      "— LIMIT must be an integer literal in 1..=100."
    );

    expect(
      formatFlowQueryErrorMessage({
        code: "invalid_cursor",
        message: "query cursor expired",
        hint: "Re-run the query from the first page."
      })
    ).toBe(
      "query cursor expired [invalid_cursor] — Hint: Re-run the query from the first page."
    );

    expect(
      formatFlowQueryErrorMessage({
        code: "parse_error",
        message: "unexpected token",
        position: { byte: 0, line: 1, column: 1 }
      })
    ).toBe("unexpected token [parse_error] (line 1, column 1, byte 0)");

    expect(
      formatFlowQueryErrorMessage({
        code: "parse_error",
        message: "unexpected token",
        detail: "   ",
        hint: ""
      })
    ).toBe("unexpected token [parse_error]");
  });

  it("decodes zero-based byte positions from server diagnostics and rejects invalid positions", async () => {
    const diagnostic = {
      code: "parse_error",
      message: "expected FROM clause",
      detail: "Queries must begin with FROM runs or FROM events.",
      hint: "Start with FROM runs WHERE partition_key = @partition ...",
      retryable: false,
      safe_to_retry: false,
      retry_after_ms: 0,
      position: { byte: 0, line: 1, column: 1 }
    };
    const client = new FerricStoreClient(
      new FakeExecutor([new FerricStoreError("expected FROM clause", { raw: diagnostic })])
    );

    const error = await client
      .query("SELECT * FROM runs")
      .catch((reason: unknown) => reason);

    expect(error).toBeInstanceOf(FlowQueryError);
    if (!(error instanceof FlowQueryError)) throw new Error("expected FlowQueryError");
    expect(error.serverMessage).toBe("expected FROM clause");
    expect(error.position).toEqual({ byte: 0, line: 1, column: 1 });
    expect(error.message).toBe(
      "expected FROM clause [parse_error] (line 1, column 1, byte 0) " +
      "— Queries must begin with FROM runs or FROM events. " +
      "Hint: Start with FROM runs WHERE partition_key = @partition ..."
    );

    for (const badPosition of [
      { byte: -1, line: 1, column: 1 },
      { byte: 0, line: 0, column: 1 },
      { byte: 0, line: 1, column: 0 }
    ]) {
      expect(
        tryDecodeFlowQueryError({ ...diagnostic, position: badPosition })
      ).toBeUndefined();
    }
  });

  it("validates query text before checking EXPLAIN prefix", async () => {
    const executor = new FakeExecutor([]);
    const client = new FerricStoreClient(executor);

    for (const invalid of [null, undefined, 42, {}, []]) {
      await expect(client.query(invalid as never)).rejects.toThrow(
        new TypeError("FLOW.QUERY query must be text")
      );
      await expect(client.explain(invalid as never)).rejects.toThrow(
        new TypeError("FLOW.QUERY query must be text")
      );
      await expect(client.explainAnalyze(invalid as never)).rejects.toThrow(
        new TypeError("FLOW.QUERY query must be text")
      );
    }

    await expect(client.query("   ")).rejects.toThrow(
      new TypeError("FLOW.QUERY query must not be empty")
    );
    await expect(
      client.query("EXPLAIN FROM runs WHERE run_id = @id RETURN RECORD", { id: "run-1" })
    ).rejects.toThrow(
      new TypeError("query does not accept EXPLAIN; use explain or explainAnalyze")
    );
    expect(executor.calls).toHaveLength(0);
  });
});
