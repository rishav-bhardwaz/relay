import { describe, expect, test } from "bun:test";
import type { Envelope } from "../src/envelope.ts";
import { Router } from "../src/router.ts";
import { MemoryTransport } from "../src/testing.ts";

const t = (name: string) => new MemoryTransport(name);
const env = (type: string) => ({ type }) as Envelope;

describe("Router", () => {
  const exact = t("exact");
  const name = t("name");
  const wide = t("wide");
  const deep = t("deep");
  const fallback = t("fallback");
  const router = new Router({
    "order.paid@v2": exact,
    "order.refunded": name,
    "order.*": wide,
    "billing.invoice.*": deep,
    "*": fallback,
  });

  test.each([
    ["order.paid@v2", "exact"],
    ["order.refunded@v1", "name"],
    ["order.paid@v1", "wide"],
    ["billing.invoice.sent@v1", "deep"],
    ["billing.payout@v1", "fallback"],
  ])("%s goes to %s", (type, expected) => {
    expect(router.route(env(type))?.name).toBe(expected);
  });

  test("no match and no fallback is undefined", () => {
    expect(new Router({ "order.*": wide }).route(env("user.created@v1"))).toBeUndefined();
  });

  test("a bare transport routes everything", () => {
    expect(new Router(fallback).route(env("anything.at_all@v1"))).toBe(fallback);
  });

  test("lists each transport once", () => {
    expect(new Router({ a: wide, b: wide }).transports()).toEqual([wide]);
  });
});
