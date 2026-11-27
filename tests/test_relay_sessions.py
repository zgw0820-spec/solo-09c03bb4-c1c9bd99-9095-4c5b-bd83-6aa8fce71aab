"""Unit tests for per-drill relay session isolation and release."""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.relay import (  # noqa: E402
    DEFAULT_SESSION_ID,
    RelayRegistry,
    RelaySession,
    SwitchRequest,
)

# Port 9 is the discard port; these tests never actually send packets upstream,
# they only bind ephemeral sockets and inspect isolated state.
UPSTREAM = ("127.0.0.1", 9)


def test_two_sessions_have_distinct_ports_rules_and_counters():
    async def scenario():
        first = RelaySession("drill_a", UPSTREAM)
        second = RelaySession("drill_b", UPSTREAM)
        await first.start(bind_port=0)
        await second.start(bind_port=0)
        try:
            # Independent client-facing ingress and server-facing old egress.
            assert first.ingress_port != second.ingress_port
            assert first.old_port != second.old_port

            await first.switch(SwitchRequest(loss_rate=0.0))
            await second.switch(SwitchRequest(loss_rate=1.0))

            # Switching allocates independent trial source ports.
            assert first.trial_port is not None
            assert second.trial_port is not None
            assert first.trial_port != second.trial_port
            assert first.old_port != second.old_port

            # Loss rules are per-session; loss_rate=1 implies full drop.
            assert first.loss_rate == 0.0
            assert first.should_drop_trial_packet() is False
            assert second.loss_rate == 1.0
            assert second.drop_new_path is True
            assert second.should_drop_trial_packet() is True

            # Counters do not leak between sessions.
            first.dropped_c2s = 0
            second.dropped_c2s = 9
            assert first.snapshot()["dropped_c2s"] == 0
            assert second.snapshot()["dropped_c2s"] == 9

            view_a = first.snapshot()
            view_b = second.snapshot()
            assert view_a["session_id"] == "drill_a"
            assert view_b["session_id"] == "drill_b"
            assert view_a["active_port"] == first.trial_port
            assert view_b["active_port"] == second.trial_port

            # Reverting one session only moves that session back to old.
            second.revert()
            assert second.active_port == second.old_port
            assert first.active_port == first.trial_port
        finally:
            first.close_transports()
            second.close_transports()

    asyncio.run(scenario())


def test_registry_release_drops_drill_session_but_keeps_default():
    async def scenario():
        registry = RelayRegistry()
        default = RelaySession(DEFAULT_SESSION_ID, UPSTREAM)
        drill = RelaySession("drill_release_me", UPSTREAM)
        await default.start(bind_port=0)
        await drill.start(bind_port=0)
        registry.sessions[DEFAULT_SESSION_ID] = default
        registry.sessions["drill_release_me"] = drill

        old_port = drill.old_port
        snapshot = registry.release_session("drill_release_me")

        # Final snapshot retains the last forwarding port and is flagged.
        assert snapshot["released"] is True
        assert snapshot["old_port"] == old_port
        assert snapshot["active_port"] == old_port
        assert "old" in snapshot["egresses"]

        # Drill session is gone; built-in default survives for legacy routes.
        assert "drill_release_me" not in registry.sessions
        assert DEFAULT_SESSION_ID in registry.sessions

        listing = registry.list_sessions()
        ids = {item["session_id"] for item in listing["sessions"]}
        assert "drill_release_me" not in ids
        assert DEFAULT_SESSION_ID in ids

        await registry.shutdown()

    asyncio.run(scenario())
