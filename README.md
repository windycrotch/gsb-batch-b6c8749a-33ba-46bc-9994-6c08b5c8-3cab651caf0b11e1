# malveon

**Your AI says "done." malveon checks the code and tells you what is really there.**

AI coding tools sound sure of themselves. An import points at a file that doesn't exist. A test was quietly deleted. A call goes to a route nothing serves. malveon reads the code your AI just changed and shows each problem with the file and line that prove it. If it can't prove something, it says so instead of guessing.

Free on your computer, with no limit and no account. This is v0.6.2.

## Try it

In your project's folder:

```bash
npx malveon
```

It checks what changed: your uncommitted edits, or your last commit if there are none. It looks for imports that point nowhere, type errors, tests that were removed or switched off, and code left unfinished. It doesn't change your files.

Just had an AI work on the project?

```bash
malveon --since HEAD~1
```

This checks the commits since that point and uses their messages as what you asked for. It needs at least two commits.

Want the whole project, not just the latest change? Run `malveon --legacy`.

## What you see

Real output from v0.6.2 on a small orders app. The AI was asked to add a CSV export button. It also imported a file that doesn't exist and deleted a test.

```
Check needs attention
malveon checked 3 files. Code read only; your app was not run.
Requested behavior: not verified by this code check.
Tests were weakened: web/format.test.js:1
  TESTS REMOVED: 2 → 1 test in this file (1 fewer); the project has 1 fewer test than at the session start
  Next: Keep the tests and fix the code, or say why they should change.
Import cannot work: web/app.js:2
  The import import from './csv-export.js' in web/app.js cannot work: the file is missing or no longer exports that name.
  Next: Fix the import path or restore what it imported.
Concern: new bugs this session: 1 confirmed structural regression(s) or broken import(s)
Details and unchecked requirements: malveon --all
```

Each problem comes with where it is, why, and what to do next. The top line is either "No problem detected in supported checks" or "Check needs attention". malveon never says "verified", because reading code is not running your app.

`malveon --all` shows every detail. `malveon --json -` prints the result as JSON for a script.

**malveon never blocks anything.** It exits 0 whenever it checked, and 1 only when it couldn't run. To fail a build yourself, have your script read the JSON: [how](docs/REFERENCE.md#failing-a-build-yourself).

## Turn on automatic checks

```bash
malveon on
```

Press Enter to confirm, then open a new session in your AI tool. After each task, malveon shows what it found. `malveon status` shows what is on and what it saw last. `malveon off` turns it off, or `malveon off --for 2h` pauses it.

A folder with no Git works too. malveon takes its own snapshot when it starts, so it can tell what your AI changed.

## The commands

```
malveon           check now (--plan FILE checks a plan, --since REF checks recent commits)
malveon on        turn on automatic checks (asks once)
malveon off       turn them off (--for 2h to pause)
malveon status    what is on, and what malveon saw last
malveon settle    mark a finding as looked at
malveon key       add your AI reviewer key (optional)
malveon account   your plan (free, unlimited)
malveon update    get the latest version
```

`malveon help languages` shows which languages and frameworks it reads.

## The optional AI reviewer

Run `malveon key` and paste your own API key. After each task, the reviewer compares the change with your request and your written rules (`AGENTS.md`, `CLAUDE.md`, `.malveon/policies.json`). It shows at most three findings, and each one must quote the changed lines.

It works with Anthropic (Claude Sonnet 5.5) and Google Gemini (Gemini 4 Hydrogen). Get a Gemini key at Google AI Studio. OpenAI (gpt-6.2-sol) is built in as experimental and hasn't been tested against the live service.

You pay your provider directly. Malveon charges nothing. Without a key, the basic checks still run, and the check for changes you didn't ask for is off.

## Check against a plan

Write a checklist of what the AI should build. A plain `PLAN.md` with `- [ ]` lines works. Then run:

```bash
malveon --plan PLAN.md
```

Each line comes back built and connected, broken, missing, half done, or skipped when there is nothing in the code to look up. More: [the plan file](docs/REFERENCE.md#the-plan-file).

## Install

Mac or Linux:

```bash
curl -fsSL https://get.malveon.com/install.sh | sh
```

Windows (PowerShell):

```powershell
irm https://get.malveon.com/install.ps1 | iex
```

Or `npm install -g malveon`, or search "malveon" in the VS Code, Cursor or Antigravity extensions. Open a new terminal and type `malveon`. It is one file with nothing else to install. More ways, plus checksum and signature details: [Install](docs/REFERENCE.md#install).

## Plugins for Claude Code, Codex and Cursor

A plugin gives your AI Malveon's tools (`malveon_check`, `malveon_scan` and the rest) and tells it to run Malveon before it says a task is done. It needs Node.js. It runs `npx malveon@0.6.2 mcp`, which downloads the signed program the first time.

```
/plugin marketplace add LadsonDavid/Malveon        # Claude Code
/plugin install malveon@malveon

codex plugin marketplace add LadsonDavid/Malveon   # Codex
codex plugin add malveon@malveon
```

Already installed? Refresh the marketplace, update the plugin, and open a new session.

Claude Code and Cursor plugins also add the hooks that capture your prompts and run the check at the end of a task. Codex bundles the same hooks, but you must review and trust them first in `/hooks`. Pick one setup per AI tool, either the plugin or `malveon on`, so the hooks don't run twice. Using the AI tool's own tools and hooks: [using it from your AI agent](docs/REFERENCE.md#use-it-from-your-ai-agent-mcp).

## What it doesn't do

malveon reads code. It doesn't click through your app, check a deployed site, or judge your business logic. A quiet result means it found nothing it could prove, not that everything works. The limits of each check: [what it can't do (yet)](docs/REFERENCE.md#what-it-cant-do-yet).

## Privacy

**Your code stays on your computer.** The basic checks never send it anywhere.

If you add a key with `malveon key`, an AI reviewer runs after each task. It sends your request, your written rules, the lines your AI added or removed, and a short list of what the basic checks found. If you also allow your build or test commands to run, it sends whether each one passed or failed. All of that goes straight from your computer to the provider you chose, never through Malveon's servers. Your key stays in your operating system's keychain or in an environment variable you set. Remove the key to stop.

malveon also sends a few anonymous usage counts: your OS and CPU type, malveon's version, which command ran, and numbers such as how many problems a check found. It never sends your code, file names, plan, prompts or commit messages. To turn it off, add `--no-telemetry` to any command, or set `MALVEON_NO_TELEMETRY=1` or `DO_NOT_TRACK=1`. Nothing is sent and no anonymous ID is created. The editor extension also follows your editor's own telemetry setting. The full list: [Usage tracking](docs/REFERENCE.md#usage-tracking).

`MALVEON_NO_UPDATE_CHECK=1` (or `DO_NOT_TRACK=1`) stops the daily update check.

## Open source and license

The code map, plan reading and plan-items check are open source (Apache-2.0, in [`pkg/`](pkg)), so you can see how a plan line becomes a verdict. The downloadable `malveon` program also contains closed code and is free to use under [BETA-LICENSE.txt](BETA-LICENSE.txt). Details: [Open source](docs/REFERENCE.md#open-source-what-you-can-read-and-what-you-cant).

## Questions or feedback

Found a bug, or a stack it handles badly? [Open a discussion](https://github.com/LadsonDavid/Malveon/discussions). That is the one place it is watched.
