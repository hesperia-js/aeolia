import { expect, test } from "bun:test";
import { fileURLToPath } from "node:url";
import { checkBranch } from "../../scripts/ci/check-branch.ts";

const root = fileURLToPath(new URL("../../", import.meta.url));
const { version } = await Bun.file(new URL("../../package.json", import.meta.url)).json();
const otherVersion = version === "999.0.0" ? "998.0.0" : "999.0.0";

test.each([
  "feature/compiler",
  "feature/compiler/scopes",
  "fix/hotfix",
  "work/browser-security",
  "work/other",
  "work/nested/example",
  "work/m3-x",
  "work/m3-aeolia-retirement-r4",
  `release/${version}`,
])("the branch gate accepts %s", async (branch) => {
  await expect(checkBranch(branch)).resolves.toBeUndefined();
});

test.each(["main", "feature/", "fix/", "hotfix/parser", "work/"])(
  "the branch gate rejects %s",
  async (branch) => {
    await expect(checkBranch(branch)).rejects.toThrow("Use feature/<name>");
  },
);

test.each(["release/v1.0.0", "release/01.0.0", "release/1.0.0+build"])(
  "the branch gate rejects malformed release %s",
  async (branch) => {
    await expect(checkBranch(branch)).rejects.toThrow(
      "Expected a stable, alpha, beta, or rc version",
    );
  },
);

test("the branch gate rejects another release version", async () => {
  await expect(checkBranch(`release/${otherVersion}`)).rejects.toThrow("must match package.json");
});

test("the workflow checks the PR head branch for same-repository pull requests", async () => {
  const workflow = Bun.YAML.parse(
    await Bun.file(new URL("../../.github/workflows/verify.yml", import.meta.url)).text(),
  ) as {
    jobs: Record<
      string,
      { steps: { name?: string; run?: string; if?: string; env?: Record<string, string> }[] }
    >;
  };
  const steps = workflow.jobs.checks?.steps.filter(
    (step) => step.name === "Check repository branch name",
  );
  const script = "scripts/ci/check-branch.ts";

  expect(steps).toStrictEqual([
    {
      name: "Check repository branch name",
      if: "github.event_name == 'pull_request' && github.event.pull_request.head.repo.full_name == github.repository",
      env: { AEOLIA_HEAD_BRANCH: "${{ github.event.pull_request.head.ref }}" },
      run: `bun ${script}`,
    },
  ]);

  async function run(branch: string) {
    const child = Bun.spawn([process.execPath, script], {
      cwd: root,
      env: { ...process.env, AEOLIA_HEAD_BRANCH: branch },
      stdout: "ignore",
      stderr: "pipe",
    });
    const [code, error] = await Promise.all([child.exited, new Response(child.stderr).text()]);

    return { code, error };
  }

  const original = process.env.AEOLIA_HEAD_BRANCH;
  const [accepted, rejected] = await Promise.all([run(`release/${version}`), run("main")]);

  expect(process.env.AEOLIA_HEAD_BRANCH).toBe(original);
  expect(accepted.code).toBe(0);
  expect(rejected.code).toBe(1);
  expect(rejected.error).toContain("Use feature/<name>");
});
