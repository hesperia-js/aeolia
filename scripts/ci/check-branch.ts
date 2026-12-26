import assert from "node:assert/strict";
import { releaseVersion } from "./check-release.ts";

export async function checkBranch(branch: string | undefined) {
  assert.ok(
    branch !== undefined &&
      (/^(feature|fix|work)\/.+$/.test(branch) || branch.startsWith("release/")),
    "Use feature/<name>, fix/<name>, work/<name>, or release/<VERSION> for repository branches",
  );

  if (branch.startsWith("release/")) {
    const { version } = releaseVersion(branch.slice("release/".length));

    assert.equal(
      version,
      (await Bun.file(new URL("../../package.json", import.meta.url)).json()).version,
      "The release branch version must match package.json",
    );
  }
}

if (import.meta.main) await checkBranch(process.env.AEOLIA_HEAD_BRANCH);
