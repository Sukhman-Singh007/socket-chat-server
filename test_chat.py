#!/usr/bin/env python3
"""Integration tests for socket-chat-server.

These tests start the real server on a free localhost port and talk
to it over real TCP sockets — no mocks of the networking. Run:

    python -m unittest test_chat -v
"""

import os
import socket
import subprocess
import sys
import threading
import time
import unittest

from server import ChatServer


class TestClient:
    """A small scripted client for tests: raw socket, line buffered."""

    def __init__(self, port):
        self.sock = socket.create_connection(("127.0.0.1", port))
        self.sock.settimeout(2.0)
        self.buf = b""

    def send(self, text):
        self.sock.sendall((text + "\n").encode("utf-8"))

    def readline(self):
        """Read one line (without the newline). Raises on timeout/close."""
        while b"\n" not in self.buf:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise ConnectionError("server closed the connection")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\n", 1)
        return line.decode("utf-8", errors="replace")

    def login(self, username):
        """Complete the username handshake. Returns the WELCOME line."""
        first = self.readline()
        assert first.startswith("USERNAME:"), first
        self.send(username)
        while True:
            line = self.readline()
            if line.startswith("WELCOME"):
                return line
            if line.startswith("ERROR:"):
                raise ValueError(line)

    def try_login(self, username):
        """Like login(), but returns the ERROR line instead of raising."""
        first = self.readline()
        assert first.startswith("USERNAME:"), first
        self.send(username)
        line = self.readline()
        if line.startswith("ERROR:"):
            return line
        if line.startswith("WELCOME"):
            return line
        raise AssertionError(f"unexpected handshake reply: {line!r}")

    def expect(self, substring, timeout=2.0):
        """Read lines until one contains substring. Fails on timeout."""
        self.sock.settimeout(timeout)
        try:
            while True:
                line = self.readline()
                if substring in line:
                    return line
        except socket.timeout:
            raise AssertionError(f"did not receive {substring!r} in time")
        finally:
            self.sock.settimeout(2.0)

    def drain(self, quiet=0.3):
        """Throw away everything the server has already sent."""
        self.sock.settimeout(quiet)
        try:
            while True:
                self.readline()
        except (socket.timeout, ConnectionError, OSError):
            pass
        finally:
            self.sock.settimeout(2.0)

    def expect_nothing(self, timeout=0.5):
        """Fail if any line arrives within the timeout."""
        self.sock.settimeout(timeout)
        try:
            line = self.readline()
            raise AssertionError(f"expected silence but got {line!r}")
        except socket.timeout:
            pass
        finally:
            self.sock.settimeout(2.0)

    def close(self):
        try:
            self.send("/quit")
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class ChatServerTestCase(unittest.TestCase):
    def setUp(self):
        self.server = ChatServer("127.0.0.1", 0)
        self.server.start()
        self.port = self.server.port
        self.clients = []

    def tearDown(self):
        for client in self.clients:
            client.close()
        self.server.stop()
        time.sleep(0.05)

    def connect(self, username):
        client = TestClient(self.port)
        client.login(username)
        self.clients.append(client)
        return client

    def test_message_broadcast_in_room(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("hello everyone")
        bob.expect("alice: hello everyone")
        # The sender also receives their own message back.
        alice.expect("alice: hello everyone")

    def test_join_room_name_is_case_insensitive(self):
        # "/join Python" and "/join python" must be the same room —
        # two spellings of one name used to split people apart.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.send("/join Python")
        alice.expect("You joined #python.")
        bob.send("/join python")
        bob.expect("You joined #python.")
        alice.expect("* bob joined #python.")
        alice.drain()
        bob.drain()
        alice.send("same room?")
        bob.expect("alice: same room?")
        alice.send("/users")
        alice.expect("Users in #python: alice, bob")

    def test_whitespace_only_line_is_ignored(self):
        # A line of only spaces used to be broadcast as "alice:    ".
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("   ")
        alice.expect_nothing()
        bob.expect_nothing()
        # Normal chat still works afterwards.
        alice.send("still here")
        bob.expect("alice: still here")

    def test_command_with_leading_spaces_is_a_command(self):
        # "  /help" used to be broadcast as chat ("alice:   /help")
        # instead of running the command — and "  /quit" made the
        # real client exit without ever seeing "Goodbye!", since the
        # client treats a stripped "/quit" as quit but the server
        # never answered it.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("  /help")
        alice.expect("Commands:")
        bob.expect_nothing()
        # A normal message with leading spaces is still chat, and
        # keeps its spaces.
        alice.drain()
        bob.drain()
        alice.send("  hello there")
        bob.expect("alice:   hello there")

    def test_client_shows_goodbye_on_quit_with_leading_spaces(self):
        # Same disagreement as above, from the real client's side:
        # typing "  /quit" exits the client, so the server must
        # answer it with "Goodbye!" like a plain "/quit".
        client_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "client.py"
        )
        proc = subprocess.run(
            [sys.executable, client_path, "--port", str(self.port)],
            input="alice\n  /quit\n",
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(proc.returncode, 0)
        self.assertIn("Goodbye!", proc.stdout)

    def test_room_isolation(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        carol = self.connect("carol")
        alice.send("/join python")
        alice.expect("You joined #python.")
        carol.send("/join python")
        carol.expect("You joined #python.")
        alice.drain()
        bob.drain()
        carol.drain()
        alice.send("secret for python room")
        carol.expect("alice: secret for python room")
        bob.expect_nothing()

    def test_private_message(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        carol = self.connect("carol")
        alice.drain()
        bob.drain()
        carol.drain()
        alice.send("/msg bob hey, just us")
        bob.expect("[DM from alice] hey, just us")
        alice.expect("[DM to bob] hey, just us")
        carol.expect_nothing()

    def test_private_message_target_is_case_insensitive(self):
        # "/msg ALICE" must reach Alice — the target used to be
        # matched case-sensitively, so the DM failed with
        # "No user named ALICE." even though Alice was online.
        alice = self.connect("Alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        bob.send("/msg ALICE hey, any case works")
        alice.expect("[DM from bob] hey, any case works")
        bob.expect("[DM to Alice] hey, any case works")
        # And DMing yourself under a different case is still a self-DM.
        alice.drain()
        alice.send("/msg alice hello me")
        alice.expect("can't send a private message to yourself")

    def test_private_message_to_missing_user(self):
        alice = self.connect("alice")
        alice.drain()
        alice.send("/msg nobody hello?")
        alice.expect("No user named nobody.")

    def test_private_message_to_self_is_rejected(self):
        # DMing yourself used to deliver two echoes ("[DM from alice]"
        # and "[DM to alice]"); now it is a friendly rejection and
        # nothing is delivered.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/msg alice hello me")
        alice.expect("can't send a private message to yourself")
        alice.expect_nothing()
        bob.expect_nothing()
        # Still chatting normally afterwards.
        alice.send("still here")
        bob.expect("alice: still here")

    def test_private_message_to_disconnected_user_keeps_sender_connected(self):
        # A target whose socket died a moment ago must not take the
        # sender down with it: the DM is dropped, the sender stays.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        dead, peer = socket.socketpair()
        peer.close()
        try:
            with self.server._lock:
                self.server._clients["ghost"] = {
                    "conn": dead, "room": "lobby"
                }
                self.server._rooms.setdefault("lobby", set()).add("ghost")
            alice.send("/msg ghost hello there")
            alice.expect("[DM to ghost] hello there")
            alice.send("still here")
            bob.expect("alice: still here")
        finally:
            with self.server._lock:
                self.server._clients.pop("ghost", None)
                members = self.server._rooms.get("lobby")
                if members is not None:
                    members.discard("ghost")
            dead.close()

    def test_username_taken(self):
        self.connect("alice")
        other = TestClient(self.port)
        self.clients.append(other)
        error = other.try_login("alice")
        self.assertIn("taken", error)
        # The server re-prompts for a username after the error.
        prompt = other.readline()
        self.assertTrue(prompt.startswith("USERNAME:"))
        other.send("alice2")
        welcome = other.readline()
        self.assertTrue(welcome.startswith("WELCOME"))

    def test_username_taken_is_case_insensitive(self):
        # "Alice" and "alice" must not both be online: /msg resolves
        # its target case-insensitively, so two spellings of one name
        # would make a DM ambiguous.
        self.connect("alice")
        other = TestClient(self.port)
        self.clients.append(other)
        error = other.try_login("ALICE")
        self.assertIn("taken", error)
        # The server re-prompts for a username after the error.
        prompt = other.readline()
        self.assertTrue(prompt.startswith("USERNAME:"))
        other.send("alice2")
        welcome = other.readline()
        self.assertTrue(welcome.startswith("WELCOME"))

    def test_rooms_and_users(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.send("/join python")
        alice.expect("You joined #python.")
        alice.send("/rooms")
        alice.expect("Rooms:")
        alice.expect("#lobby")
        alice.expect("#python")
        alice.send("/users")
        alice.expect("Users in #python: alice")
        bob.send("/users")
        bob.expect("Users in #lobby: bob")

    def test_leave_notification(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.close()
        self.clients.remove(bob)
        alice.expect("* bob left the room.")

    def test_nick_change(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/nick alicia")
        alice.expect("You are now known as alicia.")
        bob.expect("* alice is now known as alicia.")
        alice.send("it worked")
        bob.expect("alicia: it worked")

    def test_nick_to_own_name_is_a_noop(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/nick alice")
        alice.expect("You are already known as alice.")
        # Still alice, and still chatting under that name.
        alice.send("still me")
        bob.expect("alice: still me")

    def test_nick_taken(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/nick bob")
        alice.expect("That username is taken.")
        # The server keeps working after the rejected rename.
        alice.send("still here")
        bob.expect("alice: still here")

    def test_nick_taken_is_case_insensitive(self):
        # "/nick BOB" must not steal bob's name under a different
        # case — /msg would then be ambiguous about which Bob to DM.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/nick BOB")
        alice.expect("That username is taken.")
        alice.send("still here")
        bob.expect("alice: still here")

    def test_nick_to_own_name_other_case_is_a_noop(self):
        # "/nick ALICE" when you are "alice" is still your own name.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/nick ALICE")
        alice.expect("You are already known as alice.")
        alice.send("still me")
        bob.expect("alice: still me")

    def test_me_action_broadcast(self):
        # "/me waves" is broadcast to the sender's room in third
        # person ("* alice waves"), including back to the sender —
        # it used to fall through to "Unknown command: /me".
        alice = self.connect("alice")
        bob = self.connect("bob")
        carol = self.connect("carol")
        carol.send("/join python")
        carol.expect("You joined #python.")
        alice.drain()
        bob.drain()
        carol.drain()
        alice.send("/me waves hello")
        bob.expect("* alice waves hello")
        alice.expect("* alice waves hello")
        carol.expect_nothing()

    def test_me_without_action_shows_usage(self):
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()
        alice.send("/me")
        alice.expect("Usage: /me <action>")
        alice.expect_nothing()
        bob.expect_nothing()

    def test_unknown_command(self):
        alice = self.connect("alice")
        alice.drain()
        alice.send("/dance")
        alice.expect("Unknown command: /dance")

    def test_client_shows_goodbye_on_quit(self):
        # Typing /quit in the real client used to close the socket
        # the moment the command was sent, so the server's
        # "Goodbye!" reply never reached the screen (0/5 runs showed
        # it). The client now waits for that reply before closing.
        client_path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "client.py"
        )
        proc = subprocess.run(
            [sys.executable, client_path, "--port", str(self.port)],
            input="alice\n/quit\n",
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(proc.returncode, 0)
        self.assertIn("Goodbye!", proc.stdout)

    def test_empty_username_rejected(self):
        client = TestClient(self.port)
        self.clients.append(client)
        error = client.try_login("   ")
        self.assertIn("ERROR", error)

    def test_concurrent_broadcasts_do_not_interleave(self):
        # Two threads broadcasting large messages at once used to
        # interleave bytes on the receiver's socket: sendall() from
        # two threads can split a message mid-way, so the receiver
        # saw fused lines (e.g. one 1.6 MB "line" made of two
        # messages) and lost the line framing. Outbound writes are
        # now serialized, so every line arrives intact.
        alice = self.connect("alice")
        bob = self.connect("bob")
        bob.sock.settimeout(10)
        # Alice moves to another room: the flood is broadcast to the
        # lobby, so only bob receives it — and a client that never
        # reads would stall the senders' socket buffers, which is a
        # different problem from the interleaving tested here.
        alice.send("/join python")
        alice.expect("You joined #python.")
        alice.drain()
        bob.drain()
        msg_a = "A" * (512 * 1024)
        msg_b = "B" * (512 * 1024)

        def sender(msg):
            for _ in range(8):
                self.server._broadcast("lobby", msg)

        threads = [
            threading.Thread(target=sender, args=(msg_a,), daemon=True),
            threading.Thread(target=sender, args=(msg_a,), daemon=True),
            threading.Thread(target=sender, args=(msg_b,), daemon=True),
            threading.Thread(target=sender, args=(msg_b,), daemon=True),
        ]
        for t in threads:
            t.start()
        for _ in range(32):
            line = bob.readline()
            time.sleep(0.02)
            # assertTrue (not assertIn) so a failure does not dump a
            # 512 KB line into the test output.
            self.assertTrue(
                line == msg_a or line == msg_b,
                f"interleaved line of length {len(line)}",
            )
        for t in threads:
            t.join(timeout=10)

    def test_slow_reader_does_not_freeze_other_clients(self):
        # A client that stops reading used to freeze the whole room:
        # the sender's handler thread blocked in sendall() on the
        # slow socket (holding the send lock), so nobody else's
        # messages got through. Sends now go through a writer thread
        # per client, so the slow client is dropped once its queue
        # fills and everyone else keeps chatting.
        slow = TestClient(self.port)
        slow.login("slow")
        self.clients.append(slow)
        # slow never reads again after logging in.
        alice = self.connect("alice")
        bob = self.connect("bob")
        alice.drain()
        bob.drain()

        # Reader threads for alice and bob: they keep draining their
        # own share of the flood in large chunks, so they keep up
        # with it and only slow's socket fills up. (Reading with the
        # 4 KB chunks of TestClient.readline is too slow here: the
        # flood outruns it and the readers would be dropped as slow
        # clients themselves.)
        alice_data = bytearray()
        bob_data = bytearray()
        stop_reading = threading.Event()

        def drain_into(client, sink):
            client.sock.settimeout(0.5)
            try:
                while not stop_reading.is_set():
                    try:
                        chunk = client.sock.recv(65536)
                    except socket.timeout:
                        continue
                    if not chunk:
                        return
                    sink.extend(chunk)
            except OSError:
                return
            finally:
                client.sock.settimeout(2.0)

        readers = [
            threading.Thread(
                target=drain_into, args=(alice, alice_data), daemon=True
            ),
            threading.Thread(
                target=drain_into, args=(bob, bob_data), daemon=True
            ),
        ]
        for t in readers:
            t.start()
        try:
            # 400 x 32 KB is far more than slow's socket buffers can
            # hold, so on the old code the sender's handler thread
            # blocked in sendall() part-way through the flood.
            flood = "X" * (32 * 1024)
            for _ in range(400):
                try:
                    alice.send(flood)
                except (socket.timeout, OSError):
                    break
            # Alice can still chat, and bob still receives her, even
            # while slow's socket is full and slow is being dropped.
            try:
                alice.send("still here")
            except (socket.timeout, OSError):
                pass
            deadline = time.time() + 5.0
            while time.time() < deadline:
                if b"alice: still here" in bob_data:
                    break
                time.sleep(0.05)
            self.assertTrue(
                b"alice: still here" in bob_data,
                "bob never received alice's message after the flood",
            )
            # The slow reader was dropped from the server.
            deadline = time.time() + 3.0
            while time.time() < deadline:
                with self.server._lock:
                    gone = "slow" not in self.server._clients
                if gone:
                    break
                time.sleep(0.05)
            with self.server._lock:
                self.assertNotIn("slow", self.server._clients)
        finally:
            stop_reading.set()
            for t in readers:
                t.join(timeout=2)


    def test_stop_disconnects_client_in_handshake(self):
        # stop() used to disconnect only registered users: a client
        # still picking a username has a writer but no entry in
        # _clients, so its socket stayed open — and it could then
        # finish the handshake and join a stopped server.
        ghost = TestClient(self.port)
        try:
            first = ghost.readline()
            self.assertTrue(first.startswith("USERNAME:"), first)
            self.server.stop()
            # A username sent after the stop must not register.
            try:
                ghost.send("ghost")
            except OSError:
                pass
            time.sleep(0.2)
            with self.server._lock:
                self.assertNotIn("ghost", self.server._clients)
            # ... and the connection itself must be closed.
            with self.assertRaises(ConnectionError):
                ghost.readline()
        finally:
            ghost.sock.close()

    def test_server_restarts_after_stop(self):
        # start() after stop() used to do nothing: the _stop event
        # was never cleared, so the new accept loop exited at once
        # and nobody was served.
        alice = self.connect("alice")
        alice.send("hello")
        alice.expect("alice: hello")
        self.server.stop()
        # The stopped server disconnects its clients.
        with self.assertRaises(ConnectionError):
            alice.readline()
        self.server.start()
        self.port = self.server.port
        bob = self.connect("bob")
        bob.send("hi")
        bob.expect("bob: hi")
        # A username used before the restart is free again: login
        # returns the WELCOME line (it raises on an ERROR reply).
        alice_again = TestClient(self.port)
        self.clients.append(alice_again)
        welcome = alice_again.login("alice")
        self.assertIn("WELCOME alice", welcome)


if __name__ == "__main__":
    unittest.main(verbosity=2)
