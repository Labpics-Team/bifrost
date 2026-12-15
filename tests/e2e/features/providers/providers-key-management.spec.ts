import { expect, test } from "../../core/fixtures/base.fixture";
import { createProviderKeyData } from "./providers.data";

const openAIKeysPath = "/api/providers/openai/keys";

test.describe("Provider Key Management", () => {
  test.describe.configure({ mode: "serial" });
  test.use({ locale: "en-US" });

  // Track keys for cleanup in this test suite
  const managementKeys: string[] = [];
  const importedKeyMarkers: string[] = [];

  test.beforeEach(async ({ providersPage }) => {
    await providersPage.goto();
    await providersPage.selectProvider("openai");
  });

  test.afterEach(async ({ providersPage, request }) => {
    // Clean up any keys created during tests
    for (const keyName of [...managementKeys]) {
      try {
        const exists = await providersPage.keyExists(keyName, 2000);
        if (exists) {
          await providersPage.deleteKey(keyName);
        }
      } catch (error) {
        const errorMsg = error instanceof Error ? error.message : String(error);
        console.error(
          `[CLEANUP ERROR] Failed to delete provider key ${keyName}: ${errorMsg}`,
        );
      }
    }
    managementKeys.length = 0;
    for (const marker of importedKeyMarkers.splice(0)) {
      try {
        const listed = await request.get(openAIKeysPath);
        await expect(listed).toBeOK();
        const { keys }: { keys: { id: string; models: string[] | null }[] } = await listed.json();
        const ids = keys.filter((key) => key.models?.includes(marker)).map((key) => key.id);
        if (ids.length) await expect(await request.delete(openAIKeysPath, { data: { key_ids: ids } })).toBeOK();
      } catch (error) {
        console.error(`[CLEANUP ERROR] Failed to delete provider keys for ${marker}: ${String(error)}`);
      }
    }
  });

  test("should edit an existing key", async ({ providersPage }) => {
    // First add a key
    const keyData = createProviderKeyData({
      name: `Edit-Test-Key-${Date.now()}`,
      value: "sk-test-edit-key",
    });

    // Track for cleanup
    managementKeys.push(keyData.name);

    await providersPage.addKey(keyData);

    // Now edit it - set weight to 0.7
    await providersPage.editKey(keyData.name, {
      weight: 0.7,
    });

    // Verify weight was saved and displayed (wait for table to refresh after save)
    const keyRow = providersPage.getKeyRow(keyData.name);
    await expect(keyRow.getByTestId("key-weight-value")).toContainText("0.7", {
      timeout: 10000,
    });
  });

  test("should delete a key", async ({ providersPage }) => {
    // First add a key
    const keyData = createProviderKeyData({
      name: `Delete-Test-Key-${Date.now()}`,
      value: "sk-test-delete-key",
    });

    // Don't track for cleanup - we're testing delete

    await providersPage.addKey(keyData);

    // Verify it exists
    let keyExists = await providersPage.keyExists(keyData.name);
    expect(keyExists).toBe(true);

    // Delete it
    await providersPage.deleteKey(keyData.name);

    // Verify it's gone (use short timeout since we expect it to be gone)
    keyExists = await providersPage.keyExists(keyData.name, 1000);
    expect(keyExists).toBe(false);
  });

  test("should toggle key enabled state", async ({ providersPage }) => {
    // First add a key
    const keyData = createProviderKeyData({
      name: `Toggle-Test-Key-${Date.now()}`,
      value: "sk-test-toggle-key",
    });

    // Track for cleanup
    managementKeys.push(keyData.name);

    await providersPage.addKey(keyData);

    // Key starts enabled
    let isEnabled = await providersPage.getKeyEnabledState(keyData.name);
    expect(isEnabled).toBe(true);

    // Toggle to disabled
    await providersPage.toggleKeyEnabled(keyData.name);
    await expect
        .poll(async () => providersPage.getKeyEnabledState(keyData.name), {
            timeout: 10000,
        })
      .toBe(false);
    isEnabled = await providersPage.getKeyEnabledState(keyData.name);
    expect(isEnabled).toBe(false);
  });

  test("should display Allowed Models field when adding a key", async ({
    providersPage,
  }) => {
    await providersPage.addKeyBtn.click();
    await expect(providersPage.keyForm).toBeVisible();

    const allowedModels = providersPage.page.getByTestId(
      "api-keys-models-multiselect",
    );
    await expect(allowedModels).toBeVisible();

    // "All Models" should be selected by default
    await expect(allowedModels.getByText("All Models")).toBeVisible();

    await providersPage.keyCancelBtn.click();
  });

  test("should display Blocked Models field when adding a key", async ({
    providersPage,
  }) => {
    await providersPage.addKeyBtn.click();
    await expect(providersPage.keyForm).toBeVisible();

    const blockedModelsField = providersPage.page.getByTestId(
      "apikey-blacklisted-models-field",
    );
    await expect(blockedModelsField).toBeVisible();

    const blockedModelsMultiselect = providersPage.page.getByTestId(
      "api-keys-blocked-models-multiselect",
    );
    await expect(blockedModelsMultiselect).toBeVisible();

    await providersPage.keyCancelBtn.click();
  });

  test("keeps newer pasted keys when an older file read finishes", async ({ page }) => {
    await page.evaluate(() => {
      const readAsText = FileReader.prototype.readAsText;
      FileReader.prototype.readAsText = function (file, encoding) {
        FileReader.prototype.readAsText = readAsText;
        document.addEventListener("finish-import-read", () => {
          this.addEventListener("loadend", () => document.dispatchEvent(new Event("import-read-finished")), { once: true });
          readAsText.call(this, file, encoding);
        }, { once: true });
      };
    });
    const toolbar = page.getByTestId("provider-header-actions");
    await expect(toolbar).toBeVisible();
    const heights = await toolbar.locator("button").evaluateAll((buttons) =>
      buttons.map((button) => Math.round(button.getBoundingClientRect().height)),
    );
    expect(heights.length).toBeGreaterThan(1);
    expect(new Set(heights).size).toBe(1);
    await page.getByTestId("import-provider-keys").click();
    const sheet = page.getByTestId("provider-key-bulk-sheet");
    await expect(sheet.getByRole("button", { name: "Choose a file" })).toBeVisible();
    const source = sheet.getByTestId("bulk-key-source");
    const submit = sheet.getByTestId("submit-provider-key-import");
    const droppedFile = await page.evaluateHandle(() => {
      const transfer = new DataTransfer();
      transfer.items.add(new File(['["old-synthetic-secret"]'], "old.json", { type: "application/json" }));
      return transfer;
    });
    await sheet.getByTestId("bulk-key-dropzone").dispatchEvent("drop", { dataTransfer: droppedFile });
    await droppedFile.dispose();
    await expect(sheet.getByRole("status")).toBeVisible();
    await expect(submit).toBeDisabled();
    await source.fill("new-synthetic-first\nnew-synthetic-second");
    await expect(sheet.getByText("Preview: 2 keys")).toBeVisible();

    await page.evaluate(() => new Promise<void>((resolve) => {
      document.addEventListener("import-read-finished", () => resolve(), { once: true });
      document.dispatchEvent(new Event("finish-import-read"));
    }));
    await expect(source).toHaveValue("new-synthetic-first\nnew-synthetic-second");
    await expect(sheet.getByText("old.json")).toHaveCount(0);
    await expect(submit).toBeEnabled();

    await sheet.getByRole("button", { name: "Cancel" }).click();
    await page.getByTestId("import-provider-keys").click();
    await expect(source).toBeEmpty();
    await expect(submit).toBeDisabled();
  });

  test("a stationary click deletes only the selected key", async ({ page, request }) => {
    const marker = `single-selection-${Date.now()}`;
    importedKeyMarkers.push(marker);
    const names = [`${marker}-1`, `${marker}-2`];
    const created = await request.post(openAIKeysPath, {
      data: { keys: names.map(name => ({ name, value: `synthetic-${name}`, models: [marker], weight: 1, enabled: false })) },
    });
    await expect(created).toBeOK();
    const list = async () => {
      const response = await request.get(openAIKeysPath);
      await expect(response).toBeOK();
      const { keys }: { keys: { id: string; name: string }[] } = await response.json();
      return keys.filter(key => names.includes(key.name));
    };
    const original = await list();
    expect(original).toHaveLength(2);
    await page.reload();
    await page.getByTestId("provider-key-search").fill(marker);
    const rows = page.getByTestId("select-provider-key");
    const all = page.getByTestId("select-all-provider-keys");
    await expect(rows).toHaveCount(2);
    const lower = rows.last();
    const label = await lower.getAttribute("aria-label");
    const target = original.find(key => label === `Select ${key.name}`)!;
    expect(target).toBeDefined();
    await rows.first().press("Space");
    await expect(rows.first()).toBeChecked();
    await expect(lower).not.toBeChecked();
    await lower.click({ modifiers: ["Shift"] });
    await expect(all).toBeChecked();
    await all.click();
    await expect(rows.first()).not.toBeChecked();
    await expect(lower).not.toBeChecked();
    await lower.scrollIntoViewIfNeeded();
    const before = (await lower.boundingBox())!;
    await page.mouse.move(before.x + before.width / 2, before.y + before.height / 2);
    await page.mouse.down();
    try {
      await expect(page.getByTestId("delete-provider-keys")).toBeVisible();
      expect(await lower.boundingBox()).toEqual(before);
    } finally {
      await page.mouse.up();
    }
    await expect(lower).toBeChecked();
    await expect(rows.first()).not.toBeChecked();
    await expect(all).toHaveAttribute("aria-checked", "mixed");
    await page.getByTestId("delete-provider-keys").click();
    const dialog = page.getByRole("alertdialog");
    await expect(dialog).toContainText(target.name);
    const logs = new URL((await dialog.getByRole("link").getAttribute("href"))!, page.url());
    expect(logs.pathname).toBe("/workspace/logs");
    expect(Object.fromEntries(logs.searchParams)).toMatchObject({
      providers: "openai", selected_key_ids: target.id, period: "24h", grouped: "true", polling: "false",
    });
    await expect(dialog).not.toContainText(original.find(key => key.id !== target.id)!.name);
    const sent = page.waitForRequest(req => req.method() === "DELETE" && new URL(req.url()).pathname === openAIKeysPath);
    await page.getByTestId("submit-provider-key-delete").click();
    expect((await sent).postDataJSON()).toEqual({ key_ids: [target.id] });
    await expect(rows).toHaveCount(1);
    expect(await list()).toEqual(original.filter(key => key.id !== target.id));
  });

  test("imports, selects, edits and deletes a hundred keys as a batch", async ({ page }) => {
    const marker = `bulk-browser-test-${Date.now()}`;
    importedKeyMarkers.push(marker);
    const rows = page.getByTestId("select-provider-key");
    const header = page.getByTestId("select-all-provider-keys");
    const search = page.getByTestId("provider-key-search");
    const sheet = page.getByTestId("provider-key-bulk-sheet");
    let releaseWrite = () => {};
    const waitForWrite = new Promise<void>((resolve) => { releaseWrite = resolve; });

    await page.route(`**${openAIKeysPath}`, async (route) => {
      if (route.request().method() === "PUT") await waitForWrite;
      await route.continue();
    });

    try {
      await page.getByTestId("import-provider-keys").click();
      await sheet.getByTestId("bulk-key-file").setInputFiles({
        name: "synthetic.json",
        mimeType: "application/json",
        buffer: Buffer.from(JSON.stringify({
          defaults: { enabled: false, models: [marker] },
          keys: Array.from({ length: 100 }, (_, i) => ({
            value: `synthetic-${marker}-${i}`,
            weight: i % 2 ? 0.7 : 1,
          })),
        })),
      });
      await expect(sheet.getByText("Preview: 100 keys")).toBeVisible();
      await sheet.getByTestId("submit-provider-key-import").click();
      await expect(sheet).not.toBeVisible({ timeout: 30000 });

      await search.fill(marker);
      await expect(rows).toHaveCount(100);
      const availability = page.getByTestId("provider-key-filter");
      await availability.click();
      await page.getByRole("option", { name: "Enabled", exact: true }).click();
      await expect(rows).toHaveCount(0);
      await availability.click();
      await page.getByRole("option", { name: "Disabled", exact: true }).click();
      await expect(rows).toHaveCount(100);
      await rows.first().scrollIntoViewIfNeeded();
      const first = await rows.first().boundingBox();
      const fourth = await rows.nth(3).boundingBox();
      expect(first).not.toBeNull();
      expect(fourth).not.toBeNull();
      await page.mouse.move(first!.x + first!.width / 2, first!.y + first!.height / 2);
      await page.mouse.down();
      await page.mouse.move(fourth!.x + fourth!.width / 2, fourth!.y + fourth!.height / 2, { steps: 10 });
      await page.mouse.up();
      await expect(page.getByText("Selected: 4", { exact: true })).toBeVisible();
      await expect(header).toHaveAttribute("aria-checked", "mixed");

      await header.click();
      await expect(page.getByText("Selected: 100", { exact: true })).toBeVisible();
      await page.getByTestId("edit-provider-keys").click();
      const weight = sheet.getByTestId("bulk-key-weight");
      await expect(weight).toHaveAttribute("placeholder", "Mixed");
      await weight.fill("0.25");
      const save = sheet.getByTestId("submit-provider-key-edit");
      await save.click();
      await expect(save).toBeDisabled();
      await expect(sheet.getByRole("button", { name: "Cancel" })).toBeDisabled();
      await page.keyboard.press("Escape");
      await expect(sheet).toBeVisible();
      releaseWrite();
      await expect(sheet).not.toBeVisible({ timeout: 30000 });
      await expect(page.getByTestId("key-weight-value").filter({ hasText: "0.25" })).toHaveCount(100);

      if (await header.getAttribute("aria-checked") !== "true") await header.click();
      await page.getByTestId("delete-provider-keys").click();
      await page.getByTestId("submit-provider-key-delete").click();
      await expect(rows).toHaveCount(0, { timeout: 30000 });
    } finally {
      releaseWrite();
    }
  });

  test.describe("AWS SageMaker keys", () => {
    test("should create, reopen and edit a key with explicit AWS credentials", async ({ providersPage, page }) => {
      const keyName = `SageMaker-Key-${Date.now()}`;
      const createdProvider = !(await providersPage.providerExists("sagemaker"));
      try {
        if (createdProvider) {
          await providersPage.addKnownProviderFromDropdown("sagemaker");
        } else {
          await providersPage.selectProvider("sagemaker");
        }

        await providersPage.addSageMakerKey({
          name: keyName,
          accessKey: "AKIAE2ESAGEMAKER0001",
          secretKey: "e2e-sagemaker-secret-key-0001",
          region: "us-east-1",
        });
        expect(await providersPage.keyExists(keyName)).toBe(true);

        // Reopening must detect the explicit-credentials tab from the stored config and show the
        // non-secret fields verbatim; the secret key comes back masked.
        await providersPage.openKeyEditor(keyName);
        await expect(page.getByTestId("apikey-sagemaker-explicit-credentials-tab")).toHaveAttribute("data-state", "active");
        await expect(page.getByTestId("apikey-sagemaker-region-input")).toHaveValue("us-east-1");
        await expect(page.getByTestId("apikey-sagemaker-secret-key-input")).toHaveValue(/.+/);
        await expect(page.getByTestId("apikey-sagemaker-secret-key-input")).not.toHaveValue("e2e-sagemaker-secret-key-0001");

        // Saving with the masked secrets untouched must keep the stored credentials.
        await page.getByTestId("apikey-sagemaker-region-input").fill("us-west-2");
        await providersPage.keySaveBtn.click();
        await providersPage.waitForSuccessToast();
        await expect(providersPage.keyForm).not.toBeVisible({ timeout: 5000 });

        await providersPage.openKeyEditor(keyName);
        await expect(page.getByTestId("apikey-sagemaker-region-input")).toHaveValue("us-west-2");
        // Both stored credentials must survive the save, still masked.
        await expect(page.getByTestId("apikey-sagemaker-access-key-input")).toHaveValue(/.+/);
        await expect(page.getByTestId("apikey-sagemaker-secret-key-input")).toHaveValue(/.+/);
        await expect(page.getByTestId("apikey-sagemaker-secret-key-input")).not.toHaveValue("e2e-sagemaker-secret-key-0001");
        await providersPage.keyCancelBtn.click();
        await expect(providersPage.keyForm).not.toBeVisible({ timeout: 5000 });
      } finally {
        if (await providersPage.keyExists(keyName, 2000)) {
          await providersPage.deleteKey(keyName);
        }
        if (createdProvider && (await providersPage.providerExists("sagemaker"))) {
          await providersPage.deleteProvider("sagemaker", { skipToastWait: true });
          await expect(providersPage.getProviderItem("sagemaker")).toHaveCount(0, { timeout: 5000 });
        }
      }
    });
  });

  test.describe("GitHub Copilot sign in with GitHub", () => {
    let addedCopilotProvider = false;

    test.beforeEach(async ({ providersPage }) => {
      if (!(await providersPage.providerExists("github-copilot"))) {
        await providersPage.addKnownProviderFromDropdown("github-copilot");
        addedCopilotProvider = true;
      }
      await providersPage.selectProvider("github-copilot");
    });

    test.afterAll(async ({ request }) => {
      if (addedCopilotProvider) {
        await request.delete("/api/providers/github-copilot");
      }
    });

    // GitHub is mocked at the gateway's sign-in endpoints: the device flow itself needs a person
    // to approve on github.com. This pins the form side: the code is shown, polling finishes, the
    // returned token lands in the key's value, and the key saves with it.
    test("should sign in with the device flow and save the returned token as the key's value", async ({
      providersPage,
      request,
    }) => {
      const page = providersPage.page;

      await page.route("**/api/providers/github-copilot/sign-in/poll", async (route) => {
        await route.fulfill({ json: { status: "complete", token: "ghu_e2e_signed_in", login: "octocat" } });
      });
      await page.route("**/api/providers/github-copilot/sign-in", async (route) => {
        await route.fulfill({
          json: {
            device_code: "dc_e2e",
            user_code: "WDJB-MJHT",
            verification_uri: "https://github.com/login/device",
            expires_in: 900,
            interval: 1,
          },
        });
      });

      const keyName = `Copilot-Sign-In-${Date.now()}`;
      managementKeys.push(keyName);
      await providersPage.startCopilotSignIn({ name: keyName });

      await expect(page.getByTestId("copilot-sign-in-user-code")).toHaveText("WDJB-MJHT");
      await expect(page.getByTestId("copilot-sign-in-verification-link")).toHaveAttribute(
        "href",
        "https://github.com/login/device",
      );
      await expect(page.getByTestId("copilot-sign-in-status")).toContainText("Signed in as @octocat", { timeout: 10000 });
      await expect(page.getByTestId("key-input-copilot-token")).toHaveValue("ghu_e2e_signed_in");

      await providersPage.keySaveBtn.click();
      await providersPage.waitForSuccessToast();
      await expect(providersPage.keyForm).not.toBeVisible({ timeout: 5000 });

      const response = await request.get("/api/providers/github-copilot/keys");
      expect(response.ok(), await response.text()).toBeTruthy();
      const body = await response.json();
      const saved = (body.keys as Array<{ name: string; value?: { value?: string } }>).find((k) => k.name === keyName);
      expect(saved?.value?.value, "the signed-in token was not saved as the key's value").toBeTruthy();
    });
  });
});
