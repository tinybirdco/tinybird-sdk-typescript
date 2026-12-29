import { describe, expect, it } from "vitest";
import { parseDirectiveLine, stripInlineComment } from "./parser-utils.js";

describe("stripInlineComment", () => {
  it("strips inline comments preceded by whitespace", () => {
    expect(
      stripInlineComment("KAFKA_CONNECTION_NAME kafka # The name of the .connection file")
    ).toBe("KAFKA_CONNECTION_NAME kafka");
    expect(stripInlineComment("TYPE kafka\t# tab-separated comment")).toBe("TYPE kafka");
  });

  it("strips full-line comments including indented ones", () => {
    expect(stripInlineComment("# full line comment")).toBe("");
    expect(stripInlineComment("    # indented comment")).toBe("");
  });

  it("preserves # inside single quotes, double quotes, and backticks", () => {
    expect(stripInlineComment("col String DEFAULT 'a # b' # trailing comment")).toBe(
      "col String DEFAULT 'a # b'"
    );
    expect(stripInlineComment('TOKEN "my # token" READ # token comment')).toBe(
      'TOKEN "my # token" READ'
    );
    expect(stripInlineComment("col String `json:$.meta#v1` # json path comment")).toBe(
      "col String `json:$.meta#v1`"
    );
  });

  it("handles escaped quotes and trailing backslashes inside quoted strings", () => {
    expect(
      stripInlineComment("col String DEFAULT 'escaped \\' # still quoted' # real comment")
    ).toBe("col String DEFAULT 'escaped \\' # still quoted'");
    expect(
      stripInlineComment("col String DEFAULT 'trailing \\\\' # real comment")
    ).toBe("col String DEFAULT 'trailing \\\\'");
  });

  it("preserves # inside unquoted values when not preceded by whitespace", () => {
    expect(
      stripInlineComment("KAFKA_SECRET my#secret#value # comment after secret")
    ).toBe("KAFKA_SECRET my#secret#value");
    expect(
      stripInlineComment("KAFKA_SCHEMA_REGISTRY_URL https://registry.example.com/v1#frag")
    ).toBe("KAFKA_SCHEMA_REGISTRY_URL https://registry.example.com/v1#frag");
  });
});

describe("parseDirectiveLine", () => {
  it("strips inline comments from directive values", () => {
    expect(
      parseDirectiveLine("KAFKA_CONNECTION_NAME kafka # The name of the .connection file")
    ).toEqual({
      key: "KAFKA_CONNECTION_NAME",
      value: "kafka",
    });
  });

  it("returns empty key and value for comment-only lines", () => {
    expect(parseDirectiveLine("# ENGINE MergeTree")).toEqual({
      key: "",
      value: "",
    });
  });
});
