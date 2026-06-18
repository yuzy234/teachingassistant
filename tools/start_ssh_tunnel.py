#!/usr/bin/env python3
import os
import sys
import time

import pexpect


def main() -> int:
    password = os.environ.get("TUNNEL_PASSWORD")
    if not password:
        print("TUNNEL_PASSWORD is required", flush=True)
        return 2

    cmd = (
        "ssh "
        "-o ServerAliveInterval=30 "
        "-o ServerAliveCountMax=3 "
        "-o ExitOnForwardFailure=yes "
        "-o StrictHostKeyChecking=accept-new "
        "-N -L 127.0.0.1:18642:127.0.0.1:18642 "
        "root@124.221.253.32"
    )
    child = pexpect.spawn(cmd, encoding="utf-8", timeout=20)
    authed = False
    while True:
        idx = child.expect(
            [
                r"password:",
                r"yes/no",
                r"Permission denied",
                r"bind: Address already in use",
                pexpect.EOF,
                pexpect.TIMEOUT,
            ]
        )
        if idx == 0:
            child.sendline(password)
            authed = True
            break
        if idx == 1:
            child.sendline("yes")
            continue
        if idx == 2:
            print("permission denied", flush=True)
            return 3
        if idx == 3:
            print("address already in use", flush=True)
            return 4
        if idx == 4:
            print("ssh exited before auth", flush=True)
            return 5
        if idx == 5:
            break

    print(f"tunnel started authed={authed}", flush=True)
    while True:
        if not child.isalive():
            print(
                f"ssh child exited exit={child.exitstatus} signal={child.signalstatus}",
                flush=True,
            )
            return child.exitstatus or 1
        time.sleep(30)


if __name__ == "__main__":
    raise SystemExit(main())
