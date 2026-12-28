# Contributing

Orvyn is a private service run by its owner. Outside contributions are by invitation; raise an idea with the owner before writing code.

## The best way to help

Help us find things we can close.

- **Duplicates.** Comment with a link to the original issue or PR.
- **Fixed bugs.** If an open issue no longer happens on the latest release, say so and give the version.
- **Dead PRs.** If a PR is superseded or abandoned, link what replaced it.

A +1 on an existing PR is ALWAYS better than another PR. Search the open PRs before you start. If one
covers your bug, react to it, test it, and comment with what you saw.

Report bugs in issues. Put feature requests in
[Ideas discussions](https://github.com/TogetherWeOwn/orvyn/discussions/categories/ideas).

## Rules for a PR

These rules apply to every PR from outside the team, drafts included. The team is the logins in
[.github/TRIAGE_EXEMPTIONS.td](.github/TRIAGE_EXEMPTIONS.td). A PR that follows the rules can still be
closed. We do not owe a review or a merge.

<a id="prior-approval"></a>

### Fix a bug

A PR must fix a bug. A crash, a regression, and a real performance problem are bugs. A change to how
the product behaves is a feature, even when the PR calls it a fix.

A small fix for an obvious bug needs no issue. For a larger fix, link the issue that shows the bug.

A maintainer can ask you to open a PR that is not a bug fix. Link the request.

<a id="vouched-features"></a>

Vouched contributors in [.github/VOUCHED.td](.github/VOUCHED.td) can also open a small, focused
feature PR without a request. These are still closed: Cloudflare Containers, features named after or copied from other newsreaders, or anything that hardcodes the product name.

You can have 3 of these feature PRs open. A fourth is closed. Get one merged or closed, then open it
again. Bug fix PRs do not count.

<a id="one-problem"></a>

### One problem per PR

Fix one problem. Include every change that fix needs across contracts, server, clients, tests, and
docs. Cleanup, refactors, and a second fix go in their own PRs.

<a id="verification"></a>

### Show that it works

Say how you found the bug (or what your feature changes), how you checked it, and what you saw. "Tests pass" is not evidence.

UI changes need before and after screenshots. Add a short video when the change is about motion or
timing. Upload them to the PR. Do not commit them.

<a id="open-pr-limit"></a>

### 3 open PRs per person

You can have 3 open PRs. A fourth is closed when you open it. Get one merged or closed, then open it
again.

<a id="conflict-window"></a>

### Keep your PR mergeable

A PR that conflicts with its base branch gets a `needs-rebase` label. If it still conflicts after 7
days with no activity, it is closed.

Vouched contributors in [.github/VOUCHED.td](.github/VOUCHED.td) are exempt from this rule and from
the open PR limit. The [feature PR limit](#vouched-features) still applies to them.

## What a merge does

A merge to `main` does not deploy production. A maintainer starts each deploy by hand, and it ships everything on `main`, so a PR is merged only when its `Check` is green and it is ready to ship. Label a PR `preview` to get a test site of its own before merging. A database change ships as a rollback-safe expand/contract migration: the `Migrations` check fails a PR that drops or renames something that `main` still uses, and the deploy stops when the live code still uses it. See the [release runbook](docs/operations/03_release.md).

## Bans

- If we decide that you spam us with automation, you will be banned.
- If you make our lives harder as reviewers and maintainers, you will be banned. Examples are repeated
  pings, a fight over a closure, and a second account to get around a limit.

A banned account is denounced in [.github/VOUCHED.td](.github/VOUCHED.td). Any issue or PR it opens
is closed when it is opened.

<a id="closure-and-reconsideration"></a>

## When your PR is closed

A PR that breaks a rule gets a notice that names the rule and says how to fix it. The PR closes 72
hours later. A reply or a push in that time sends it back for another look.

After it is closed, fix the problem and comment on the PR, or open a focused replacement PR that links
the old one.

## Licensing your contribution

By opening a pull request, you confirm that the contribution is your own work or that you have the right to submit it. You grant TWO Gaming LLC a perpetual, worldwide, irrevocable, royalty-free licence to use, copy, modify, distribute, sublicense and relicense it, as part of **Orvyn** or otherwise, on any terms TWO Gaming LLC chooses. Questions go to [legal@two.gg](mailto:legal@two.gg).

## Forks and branding

If you want changes outside our scope, raise them with the owner first. This repository is private and all rights are reserved by TWO Gaming LLC: no licence is granted to copy, fork, or redistribute the source code.

## Setup

See the [development runbook](docs/operations/00_development.md#first-checkout).
