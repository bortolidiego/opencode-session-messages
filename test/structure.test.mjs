// RED tests for docs/specs/plugin-publico.md ("Criteria of done", items 3, 4, 5
// and the package.json design). The package scaffolding does not exist yet:
// these tests FAIL today and turn green as the spec is implemented.
//
// Fixed interface asserted here:
// - package.json: name "opencode-session-messages", "type": "module",
//   exports "." and "./tui" pointing at existing files, dependency
//   "@opencode/plugin", license "MIT".
// - README.md (English) and README.pt-BR.md, both mentioning the install URL
//   github:bortolidiego/opencode-session-messages.
// - LICENSE: MIT, holder bortolidiego.
// - CI workflow under .github/workflows running `node --test`.
// - No versioned file may contain the private-setup terms listed in item 3.
//   The list itself is NOT versioned: it lives in
//   docs/specs/forbidden-terms.txt (git-ignored, one literal case-sensitive
//   term per line) and the test SKIPS when that file is absent, so CI never
//   needs the private data. The scan covers ALL versioned files, including
//   test/. The only exception is the author handle bortolidiego, which is
//   stripped before matching. Shape checks (IP address, email) are patterns,
//   not private strings, so they stay in this file.
import { execFileSync } from "node:child_process"
import { existsSync, readdirSync, readFileSync } from "node:fs"
import path from "node:path"
import { fileURLToPath } from "node:url"
import { test } from "node:test"
import assert from "node:assert/strict"

const ROOT = fileURLToPath(new URL("../", import.meta.url))
const read = (relative) => readFileSync(path.join(ROOT, relative), "utf8")

test("package.json declares the installable public plugin", () => {
  assert.ok(existsSync(path.join(ROOT, "package.json")), "package.json should exist")
  const pkg = JSON.parse(read("package.json"))
  assert.equal(pkg.name, "opencode-session-messages", "the package name is fixed")
  assert.equal(pkg.type, "module", "the package is ESM")
  assert.equal(pkg.license, "MIT", "the license is MIT")
  assert.ok(pkg.dependencies?.["@opencode/plugin"], "@opencode/plugin should be a dependency")
  for (const entry of [".", "./tui"]) {
    const value = pkg.exports?.[entry]
    const target = typeof value === "string" ? value : value?.default
    assert.ok(typeof target === "string", `exports["${entry}"] should point at a file`)
    assert.ok(existsSync(path.join(ROOT, target)), `exports["${entry}"] -> ${target} should exist`)
  }
})

test("READMEs and LICENSE exist with the install URL and MIT holder", () => {
  for (const file of ["README.md", "README.pt-BR.md"]) {
    const body = read(file)
    assert.ok(body.trim().length > 0, `${file} should not be empty`)
    assert.ok(
      body.includes("github:bortolidiego/opencode-session-messages"),
      `${file} should mention the install URL`,
    )
  }
  const license = read("LICENSE")
  assert.ok(license.includes("MIT"), "LICENSE should be the MIT license")
  assert.ok(license.includes("bortolidiego"), "LICENSE holder should be bortolidiego")
})

test("CI workflow runs node --test", () => {
  const dir = path.join(ROOT, ".github", "workflows")
  assert.ok(existsSync(dir), ".github/workflows should exist")
  const files = readdirSync(dir).filter((f) => /\.(yml|yaml)$/.test(f))
  assert.ok(files.length >= 1, "at least one CI workflow should exist")
  const any = files.some((f) => read(path.join(".github", "workflows", f)).includes("node --test"))
  assert.ok(any, "some workflow should run node --test")
})

test("no versioned file carries the private setup (item 3)", (t) => {
  const termsFile = path.join(ROOT, "docs", "specs", "forbidden-terms.txt")
  if (!existsSync(termsFile)) {
    t.skip("docs/specs/forbidden-terms.txt is absent (the untracked list of private terms)")
    return
  }
  const terms = readFileSync(termsFile, "utf8")
    .split("\n")
    .map((line) => line.trim())
    .filter((line) => line !== "" && !line.startsWith("#"))
  assert.ok(terms.length > 0, "the terms file should list at least one term")

  // Shape checks are patterns, not private strings, so they stay here.
  const PATTERNS = [
    /\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b/,
    /[a-z0-9._%+-]+@[a-z0-9-]+\.[a-z]{2,}/i,
  ]
  const files = execFileSync("git", ["ls-files", "-z"], { cwd: ROOT })
    .toString()
    .split("\0")
    .filter(Boolean)
  assert.ok(files.length > 0, "git ls-files should list the versioned files")
  const offenders = []
  for (const file of files) {
    // Exception: the author handle bortolidiego is allowed anywhere.
    const body = readFileSync(path.join(ROOT, file), "utf8").replaceAll("bortolidiego", "")
    for (const term of terms) {
      if (body.includes(term)) offenders.push(`${file} contains ${JSON.stringify(term)}`)
    }
    for (const pattern of PATTERNS) {
      if (pattern.test(body)) offenders.push(`${file} matches ${pattern}`)
    }
  }
  assert.deepEqual(offenders, [], "no versioned file may carry the private setup")
})
