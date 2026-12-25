// Run: node tests/web-permission-modes.mjs /path/to/playwright/index.mjs --folders
import { mkdirSync, existsSync } from "node:fs";
import { execFileSync } from "node:child_process";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";

export async function folders({ page, root, call, click }) {
  const open = () => page.locator('[aria-label="Add project"]').first().click();
  const existing = root + "/ws/project/已有项目-demo";
  mkdirSync(existing, { recursive: true });
  async function registered(path) {
    for (let i = 0; i < 40; i++) {
      const list = await call("project.list.request", {});
      if (list.projects.some((p) => p.projectRootPath === path)) return;
      await sleep(100);
    }
    throw Error("project not registered");
  }
  async function capture(kind) {
    const png = root + "/folders.png";
    await page.screenshot({ path: png, mask: [page.getByText(/^srv_/)] });
    execFileSync("python3", [
      "-c",
      "from PIL import Image; import sys; im=Image.open(sys.argv[1]); im.thumbnail((1440,1440)); im.save(sys.argv[2], quality=72)",
      png,
      "target/project-folders-" + kind + ".webp",
    ]);
  }
  try {
    await open();
    const search = page
      .getByPlaceholder("Search folders or enter a path")
      .first();
    await search.fill("已有项目");
    const row = page.getByTestId(
      "add-project-flow-folder-" + encodeURIComponent(existing)
    );
    await row.waitFor();
    await capture("existing");
    await search.fill("~/ws/project/已有");
    await sleep(500);
    await row.click();
    if (await page.getByTestId("add-project-flow-submit").isVisible())
      await page.getByTestId("add-project-flow-submit").click();
    await registered(existing);
    console.log("PASS search and add existing project");
    await open();
    await click("New folder");
    await page.getByPlaceholder("my-project").fill("new-project");
    await capture("new");
    await click("Create project");
    const created = [root + "/new-project", root + "/ws/project/new-project"];
    for (let i = 0; i < 40 && !created.some((p) => existsSync(p)); i++)
      await sleep(100);
    const path = created.find((p) => existsSync(p));
    assert(path);
    await registered(path);
    console.log("PASS create and register new folder");
  } catch (error) {
    console.log((await page.locator("body").innerText()).slice(-740));
    throw error;
  }
}
