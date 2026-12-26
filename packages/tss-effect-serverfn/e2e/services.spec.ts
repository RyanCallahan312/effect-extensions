import { expect } from "@playwright/test";
import type { Locator, Page, Response } from "@playwright/test";
import { Effect, Schema } from "effect";

import { tryNative } from "../test/native-failure.ts";
import { clickForResponse, readRenderedJson, test } from "./fixtures.ts";

const isMutation = (response: Response) =>
  response.url().includes("/_serverFn/") &&
  response.request().method() === "POST";

const submitMutation = (page: Page, save: Locator) =>
  clickForResponse(page, isMutation, save);

test("mobile presets bring the actual result into view without horizontal overflow", async ({
  page,
}) => {
  await page.setViewportSize({ height: 844, width: 390 });
  await page.goto("/");
  await page
    .getByRole("button", { exact: true, name: "Server defect" })
    .click();
  await expect(page.getByRole("alert")).toHaveText("Something went wrong");
  await expect(page.getByLabel("Response payload")).toBeInViewport();
  expect(
    await page.evaluate(
      () => document.documentElement.scrollWidth <= window.innerWidth
    )
  ).toBe(true);
});

test("scenario buttons display exact public failures, recovery, and successful saves", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const status = page.getByRole("status", { name: "Request status" });
  const saveStatus = page.getByRole("status", { name: "Save status" });
  const savedTitle = page.getByLabel("Saved title");
  const recovery = page.getByLabel("Recover missing notes with catchTag");
  const payload = page.getByLabel("Response payload");
  await expect(status).toHaveText("Ready");

  const before = (await savedTitle.textContent()) ?? "";

  const Missing = Schema.TaggedStruct("NoteMissing", {
    message: Schema.String,
  });

  await run(
    Effect.forEach(
      [
        {
          id: "1",
          label: "Invalid input",
          payload: { code: "INVALID_INPUT", message: "Invalid input" },
          title: "",
        },
        {
          id: "missing",
          label: "Missing note",

          payload: Missing.make({ message: "Note does not exist" }),
          title: "Missing note example",
        },
        {
          id: "1",
          label: "Server defect",
          payload: { code: "INTERNAL", message: "Something went wrong" },
          title: "crash",
        },
      ],
      (scenario) =>
        tryNative(async () => {
          await page
            .getByRole("button", { exact: true, name: scenario.label })
            .click();
          await expect(status).toHaveText("Failure");
          await expect(page.getByRole("alert")).toHaveText(
            scenario.payload.message
          );
          expect(await readRenderedJson(payload)).toEqual(scenario.payload);
          expect(
            await readRenderedJson(page.getByLabel("Submitted input"))
          ).toEqual({
            id: scenario.id,
            title: scenario.title,
          });
          await expect(page.getByLabel("Note ID")).toHaveValue(scenario.id);
          await expect(page.getByLabel("Title", { exact: true })).toHaveValue(
            scenario.title
          );
          await expect(savedTitle).toHaveText(before);
          await expect(recovery).not.toBeChecked();
          await expect(saveStatus).toHaveCount(0);
          await expect(page.locator("body")).not.toContainText(
            "services-private-diagnostic"
          );
        }),
      { concurrency: 1, discard: true }
    )
  );

  await page
    .getByRole("button", { exact: true, name: "Recover missing note" })
    .click();
  await expect(status).toHaveText("Success");
  await expect(saveStatus).toHaveText("Skipped missing note");
  expect(await readRenderedJson(payload)).toEqual({
    saved: false,
    title: null,
  });
  await expect(recovery).toBeChecked();
  await expect(savedTitle).toHaveText(before);
  await expect(page.getByRole("alert")).toHaveCount(0);
  await expect(
    page.getByText("POST · renameNoteIfPresent", { exact: true })
  ).toBeVisible();

  await page
    .getByRole("button", { exact: true, name: "Successful save" })
    .click();
  await expect(saveStatus).toHaveText("Saved");
  expect(await readRenderedJson(payload)).toEqual({
    saved: true,
    title: "Saved from a preset",
  });
  await expect(recovery).not.toBeChecked();
  await expect(savedTitle).toHaveText("Saved from a preset");
  await page.reload();
  await expect(savedTitle).toHaveText("Saved from a preset");
});

test("mutates the service, refreshes the loader, and persists across reloads", async ({
  page,
  request,
  run,
}) => {
  await page.goto("/");
  const save = page.getByRole("button", { name: "Save note" });
  const savedTitle = page.getByLabel("Saved title");
  await expect(save).toBeEnabled();
  await page.getByLabel("Title", { exact: true }).fill("Saved by the browser");

  const response = await run(submitMutation(page, save));

  expect(response.ok()).toBe(true);
  expect(await response.text()).toContain("Saved by the browser");
  await expect(page.getByRole("status", { name: "Save status" })).toHaveText(
    "Saved"
  );
  await expect(savedTitle).toHaveText("Saved by the browser");

  const document = await request.get("/");
  expect(document.ok()).toBe(true);
  expect(await document.text()).toContain("Saved by the browser");
  await page.reload();
  await expect(savedTitle).toHaveText("Saved by the browser");
});

test("catchTag turns a missing note into a successful skip and still allows mutations", async ({
  page,
  run,
}) => {
  await page.goto("/");
  const save = page.getByRole("button", { name: "Save note" });
  const saveStatus = page.getByRole("status", { name: "Save status" });
  const savedTitle = page.getByLabel("Saved title");
  const recovery = page.getByLabel("Recover missing notes with catchTag");
  const title = page.getByLabel("Title", { exact: true });
  await expect(save).toBeEnabled();

  const before = await savedTitle.textContent();

  expect(before).not.toBeNull();
  await recovery.check();
  await page.getByLabel("Note ID").fill("missing");
  await title.fill("Saved after recovery");

  const response = await run(submitMutation(page, save));

  expect(response.ok()).toBe(true);
  await expect(saveStatus).toHaveText("Skipped missing note");
  await expect(page.getByRole("alert")).toHaveCount(0);
  await expect(savedTitle).toHaveText(before ?? "");
  await page.reload();
  await expect(savedTitle).toHaveText(before ?? "");
  await expect(save).toBeEnabled();
  await recovery.check();
  await title.fill("Saved after recovery");
  await save.click();
  await expect(saveStatus).toHaveText("Saved");
  await expect(savedTitle).toHaveText("Saved after recovery");
});

for (const scenario of [
  { message: "Invalid input", name: "Schema rejection", title: "" },
  { message: "Something went wrong", name: "defect", title: "crash" },
]) {
  test(`catchTag does not swallow a ${scenario.name}`, async ({ page }) => {
    await page.goto("/");
    const save = page.getByRole("button", { name: "Save note" });
    const savedTitle = page.getByLabel("Saved title");
    await expect(save).toBeEnabled();

    const before = await savedTitle.textContent();

    expect(before).not.toBeNull();
    await page.getByLabel("Recover missing notes with catchTag").check();
    await page.getByLabel("Title", { exact: true }).fill(scenario.title);
    await save.click();
    await expect(page.getByRole("alert")).toHaveText(scenario.message);
    await expect(page.getByRole("status", { name: "Save status" })).toHaveCount(
      0
    );
    await page.reload();
    await expect(savedTitle).toHaveText(before ?? "");
  });
}

for (const scenario of [
  { id: "1", message: "Invalid input", name: "schema failure", title: "" },
  {
    id: "missing",
    message: "Note does not exist",
    name: "approved business error",
    title: "Hello",
  },
  {
    id: "1",
    message: "Something went wrong",
    name: "private defect",
    title: "crash",
  },
]) {
  test(`handles ${scenario.name} without leaking diagnostics or mutating state`, async ({
    page,
    run,
  }) => {
    await page.goto("/");
    const save = page.getByRole("button", { name: "Save note" });
    const savedTitle = page.getByLabel("Saved title");
    await expect(save).toBeEnabled();

    const before = await savedTitle.textContent();

    expect(before).not.toBeNull();
    await page.getByLabel("Note ID").fill(scenario.id);
    await page.getByLabel("Title", { exact: true }).fill(scenario.title);

    const response = await run(submitMutation(page, save));

    const body = await response.text();
    expect(body).not.toContain("services-private-diagnostic");

    if (scenario.name === "schema failure") {
      expect(response.status()).toBe(400);
      expect(body).toContain("INVALID_INPUT");
    }

    await expect(page.getByRole("alert")).toHaveText(scenario.message);
    await expect(savedTitle).toHaveText(before ?? "");
    await page.reload();
    await expect(savedTitle).toHaveText(before ?? "");
  });
}

test("keeps service implementation out of delivered browser JavaScript", async ({
  page,
  run,
}) => {
  await run(
    Effect.gen(function* deliveredScripts() {
      const scripts: Response[] = [];

      const record = (response: Response) => {
        if (response.request().resourceType() === "script" && response.ok()) {
          scripts.push(response);
        }
      };

      yield* Effect.acquireRelease(
        Effect.sync(() => page.on("response", record)),
        () => Effect.sync(() => page.off("response", record))
      );
      yield* tryNative(async () => await page.goto("/"));
      yield* tryNative(async () => {
        await expect(
          page.getByRole("button", { name: "Save note" })
        ).toBeEnabled();
      });
      expect(scripts.length).toBeGreaterThan(0);

      for (const script of scripts) {
        const source = yield* tryNative(async () => await script.text());
        expect(source).not.toContain("services-private-diagnostic");
        expect(source).not.toContain("example/Notes");
        expect(source).not.toContain("processingCause");
      }
    }).pipe(Effect.scoped)
  );
});
