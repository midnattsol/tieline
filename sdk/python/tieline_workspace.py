"""Reviewed Git transactions. All commands are local and explicitly invoked."""
import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


def git(root, *args):
    return subprocess.check_output(["git", "-C", root, *args], text=True).strip()


def clean(root):
    if git(root, "status", "--porcelain", "--untracked-files=all"):
        raise SystemExit(f"uncommitted changes in {root}")


def save(path, data):
    with tempfile.NamedTemporaryFile("w", dir=path.parent, delete=False) as file:
        json.dump(data, file)
        file.flush()
        os.fsync(file.fileno())
    os.replace(file.name, path)


def begin(parser, root, record, head):
    if record.exists():
        parser.error("transaction exists")
    branch = git(root, "symbolic-ref", "HEAD")
    parent = Path(tempfile.mkdtemp(prefix="tieline-"))
    tree = parent / "work"
    git(root, "worktree", "add", "--detach", str(tree), head)
    save(record, dict(base=head, tree=str(tree), branch=branch))
    print(tree)


def load_transaction(parser, root, record):
    meta = json.loads(record.read_text())
    tree = Path(meta["tree"])
    if tree.resolve() != Path(git(tree, "rev-parse", "--show-toplevel")).resolve():
        parser.error("unexpected worktree")
    if Path(git(tree, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve() != Path(
            git(root, "rev-parse", "--path-format=absolute", "--git-common-dir")).resolve():
        parser.error("worktree belongs to another repository")
    return meta, tree


def propose(parser, record, meta, tree, transaction_id):
    base = meta["base"]
    git(tree, "add", "-A")
    if git(tree, "diff", "--cached", "--name-only"):
        git(tree, "commit", "-m", "Proposal " + transaction_id)
    tip = git(tree, "rev-parse", "HEAD")
    git(tree, "merge-base", "--is-ancestor", base, tip)
    if tip == base:
        parser.error("empty proposal")
    meta.update(proposal=tip, validated=None)
    save(record, meta)
    print(tip)


def rollback(parser, root, record, meta, tree, tip):
    base = meta["base"]
    clean(tree)
    if tip not in (base, meta.get("proposal")):
        parser.error("worktree has unreviewed commits")
    if git(tree, "ls-files", "--others", "--ignored", "--exclude-standard"):
        parser.error("remove or preserve ignored artifacts first")
    if tip != base:
        # Keep proposed commits reachable after discarding the checkout.
        git(root, "update-ref", "refs/tieline/archive/" + tip, tip)
    git(root, "worktree", "remove", str(tree))
    record.unlink()
    tree.parent.rmdir()


def validate(parser, record, meta, tree, tip, command):
    if not command:
        parser.error("provide a validation executable and arguments")
    meta["validated"] = None
    save(record, meta)
    subprocess.run(command, cwd=tree, check=True,
                   env={k: v for k, v in os.environ.items() if not k.startswith("TIELINE_")})
    clean(tree)
    if git(tree, "rev-parse", "HEAD") != tip:
        parser.error("revision changed during validation")
    meta["validated"] = tip
    save(record, meta)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("op", choices=["begin", "propose", "diff", "validate", "commit", "rollback"])
    parser.add_argument("id")
    parser.add_argument("args", nargs=argparse.REMAINDER)
    options = parser.parse_args()
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", options.id):
        parser.error("invalid transaction name")
    root = Path(git(".", "rev-parse", "--show-toplevel"))
    storage = Path(git(root, "rev-parse", "--absolute-git-dir")) / "tieline"
    storage.mkdir(mode=0o700, exist_ok=True)
    # Serialize the base check and merge across transactions in this checkout.
    lock = (storage / "workspace.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX)
    record = storage / (options.id + ".json")
    op = options.op
    head = git(root, "rev-parse", "HEAD")
    if op == "begin":
        return begin(parser, root, record, head)
    meta, tree = load_transaction(parser, root, record)
    base = meta["base"]
    tip = git(tree, "rev-parse", "HEAD")
    if op == "propose":
        propose(parser, record, meta, tree, options.id)
    elif op == "diff":
        print(git(tree, "diff", "--no-ext-diff", base))
    elif op == "rollback":
        rollback(parser, root, record, meta, tree, tip)
    else:
        clean(tree)
        if tip != meta.get("proposal"):
            parser.error("propose the current revision first")
        if op == "validate":
            validate(parser, record, meta, tree, tip, options.args)
        elif op == "commit":
            clean(root)
            if options.args != [tip] or meta.get("validated") != tip:
                parser.error("explicitly supply the validated commit hash")
            if head != base or git(root, "symbolic-ref", "HEAD") != meta["branch"]:
                parser.error("base changed, review a fresh proposal")
            git(root, "merge", "--ff-only", "--no-overwrite-ignore", tip)
            print(tip)


if __name__ == "__main__":
    main()
