import { expect, open, test } from "nsh/test";

test("renders app root", async () => {
  const app = await open(".");
  expect(app.texts()).toContain("pcode");
});
