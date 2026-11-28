"""Research commands; secret material arrives on an inherited descriptor only."""

import argparse
import json
import os
import resource
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--secret-fd", type=int, default=0)
    parser.add_argument(
        "--test-kdf",
        type=int,
        default=None,
        help="explicit diagnostic-only nonproduction scrypt factor",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    publish = commands.add_parser("publish")
    publish.add_argument("source")
    publish.add_argument("store")
    publish.add_argument("final_name")
    publish.add_argument("--inventory-sha256", required=True)
    for name in ("upload-resume", "progress", "logging"):
        publish.add_argument("--" + name, action=argparse.BooleanOptionalAction, default=False)
    read = commands.add_parser("recover")
    read.add_argument("archive")
    read.add_argument("destination")
    read.add_argument("--ciphertext-sha256", default=None)
    read.add_argument("--artifact-set-sha256", default=None)
    args = parser.parse_args()
    secret = bytearray()
    while len(secret) <= 4096:
        part = os.read(args.secret_fd, 4097 - len(secret))
        if not part:
            break
        secret.extend(part)
    if not 1 <= len(secret) <= 4096:
        parser.error("secret descriptor must supply between 1 and 4096 bytes, then EOF")
    log_n = 18 if args.test_kdf is None else args.test_kdf
    try:
        if args.command == "publish":
            from pathlib import Path

            from writer import Options, publish

            result = publish(
                args.source,
                Path(args.source) / "inventory.jsonl",
                args.inventory_sha256,
                args.store,
                args.final_name,
                bytes(secret),
                options=Options(args.upload_resume, args.progress, args.logging),
                log_n=log_n,
                allow_test_kdf=args.test_kdf is not None,
            )
        else:
            from reader import recover

            result = recover(
                args.archive,
                args.destination,
                bytes(secret),
                expected_ciphertext_sha256=args.ciphertext_sha256,
                expected_artifact_set_sha256=args.artifact_set_sha256,
                log_n=log_n,
                allow_test_kdf=args.test_kdf is not None,
            )
        usage = resource.getrusage(resource.RUSAGE_SELF)
        result["process_max_rss_kib"] = usage.ru_maxrss
        result["process_user_cpu_seconds"] = usage.ru_utime
        result["process_system_cpu_seconds"] = usage.ru_stime
        print(json.dumps(result, sort_keys=True))
        return 0
    except Exception as exc:
        from stream_io import PublicationUncertain

        status = "publication-uncertain" if isinstance(exc, PublicationUncertain) else "failed"
        print(
            json.dumps(
                {"status": status, "error_type": type(exc).__name__, "reason": str(exc)},
                sort_keys=True,
            )
        )
        return 1
    finally:
        secret[:] = b"\0" * len(secret)


if __name__ == "__main__":
    sys.exit(main())
