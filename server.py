#!/usr/bin/env python3
"""socket-chat-server — a multithreaded TCP chat server.

Run:
    python server.py [--host 127.0.0.1] [--port 65432]

Clients connect with the matching client (see client.py) or with any
TCP client such as telnet / netcat. The protocol is plain text, one
line per message:

  * The server asks for a username first (must be unique).
  * Any line that is not a command is broadcast to everyone in the
    sender's current room, including the sender.
  * Lines starting with "/" are commands — type /help in the client
    for the full list.

Rooms are created on demand with /join. Room names are
case-insensitive: "/join Python" and "/join python" are the same room.
Private messages go with /msg <user> <text>. One thread reads each
connected client and a second thread writes to it, so a client that
stops reading can block only its own writer thread; all shared state
(who is in which room) is guarded by a single lock.

This is a learning / portfolio project, not a production chat
service: traffic is unencrypted and there is no authentication
beyond picking a username. Run it on localhost, or on a trusted
local network only.
"""

import argparse
import queue
import re
import socket
import threading
import time

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 65432
LOBBY = "lobby"

# How many messages may sit unsent in one client's writer queue
# before the server gives up on that client and disconnects it.
# A client that stops reading fills this quickly; a client on a
# slow-but-working connection never gets near it.
MAX_PENDING_MESSAGES = 100

USERNAME_RE = re.compile(r"^[A-Za-z0-9_-]{1,20}$")
ROOM_RE = re.compile(r"^[A-Za-z0-9_-]{1,30}$")

HELP_LINES = [
    "Commands:",
    "  /help                  Show this list.",
    "  /rooms                 List rooms and how many people are in each.",
    "  /users                 List users in your current room.",
    "  /join <room>           Move to a room (created if it does not exist).",
    "  /msg <user> <text>     Send a private message to one user.",
    "  /me <action>           Send an action, e.g. /me waves hello.",
    "  /nick <name>           Change your username.",
    "  /quit                  Leave the chat.",
    "Anything else is sent to everyone in your current room.",
]


class _ClientWriter:
    """One writer thread per connection.

    The thread that handles a client (reading its lines, running its
    commands, broadcasting its messages) never writes to a socket
    directly: it only enqueues messages here, and this thread does
    the blocking sendall() calls. A client that stops reading can
    therefore block only its own writer thread — never the sender's
    handler thread, and never anyone else's messages. Because each
    socket is written by exactly one thread, messages from different
    senders also cannot interleave on the wire.

    The queue is bounded: if a client falls more than
    MAX_PENDING_MESSAGES behind, enqueueing fails and the caller
    drops the client instead of letting the queue grow without
    bound. That is the backpressure — a client that never reads gets
    disconnected, and the rest of the room keeps chatting.
    """

    def __init__(self, conn):
        self._conn = conn
        self._queue = queue.Queue(maxsize=MAX_PENDING_MESSAGES)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def send(self, message):
        """Enqueue one message. Returns False if the queue is full."""
        try:
            self._queue.put_nowait(message)
            return True
        except queue.Full:
            return False

    def flush(self, timeout=2.0):
        """Wait until everything queued has been sent, or the timeout
        passes. Lets a disconnecting client still receive its last
        messages (notably the "Goodbye!" reply to /quit) before its
        socket is closed. Returns False if the writer died or the
        timeout passed with messages still unsent."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if self._queue.unfinished_tasks == 0:
                return True
            if not self._thread.is_alive():
                return False
            time.sleep(0.01)
        return False

    def stop(self):
        """Ask the writer thread to exit once the queue drains."""
        self._stop.set()
        try:
            self._queue.put_nowait(None)
        except queue.Full:
            pass

    def _run(self):
        while True:
            try:
                message = self._queue.get(timeout=0.5)
            except queue.Empty:
                if self._stop.is_set():
                    return
                continue
            try:
                if message is None:
                    return
                for line in message.split("\n"):
                    self._conn.sendall((line + "\n").encode("utf-8"))
            except OSError:
                return
            finally:
                self._queue.task_done()


class ChatServer:
    """A TCP chat server. One reader thread and one writer thread per
    client, one lock for shared state."""

    def __init__(self, host=DEFAULT_HOST, port=DEFAULT_PORT):
        self.host = host
        self.port = port
        self._sock = None
        self._stop = threading.Event()
        self._lock = threading.Lock()
        # conn -> _ClientWriter for that connection. Every outbound
        # write goes through the connection's writer thread (see
        # _ClientWriter): the handler threads only enqueue, so a
        # client that stops reading blocks only its own writer
        # thread and is dropped once its queue fills, instead of
        # freezing the sender's handler thread.
        self._writers = {}
        # username -> {"conn": socket, "room": str}
        self._clients = {}
        # room name -> set of usernames
        self._rooms = {LOBBY: set()}
        self._accept_thread = None

    # -- lifecycle -----------------------------------------------------

    def start(self):
        """Bind, listen, and start accepting clients in a background thread.

        Safe to call again after stop(): the stop flag is cleared and
        the client/room state is reset (everyone was disconnected by
        stop(), so the old usernames and rooms are gone), so the
        restarted server accepts new clients and previously used
        usernames are free again.
        """
        self._stop.clear()
        with self._lock:
            self._clients = {}
            self._rooms = {LOBBY: set()}
            self._writers = {}
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind((self.host, self.port))
        # If port 0 was requested, the OS picked a free one — record it.
        self.port = self._sock.getsockname()[1]
        self._sock.listen(50)
        self._sock.settimeout(0.5)
        print(f"Chat server listening on {self.host}:{self.port}")
        print("Press Ctrl+C to stop.")
        self._accept_thread = threading.Thread(
            target=self._accept_loop, daemon=True
        )
        self._accept_thread.start()

    def serve_forever(self):
        """Start the server and block until it is stopped (Ctrl+C)."""
        self.start()
        try:
            while not self._stop.is_set():
                self._stop.wait(1)
        except KeyboardInterrupt:
            print("\nShutting down...")
        finally:
            self.stop()

    def stop(self):
        """Stop accepting and disconnect every client. Idempotent."""
        self._stop.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        # Disconnect EVERY connection, not just registered users: a
        # client still in the username handshake has a writer but no
        # entry in _clients, so closing only _clients left it
        # connected — it could then finish the handshake and join a
        # stopped server. Every connection has a writer, so the
        # writers dict is the complete list.
        with self._lock:
            writers = list(self._writers.values())
            conns = list(self._writers.keys())
        for writer in writers:
            writer.stop()
        for conn in conns:
            self._close_conn(conn)
        # Let the accept loop exit (its socket is closed) before a
        # later start() binds a new one, so the old thread can never
        # accept on the new socket.
        if self._accept_thread is not None:
            self._accept_thread.join(timeout=2.0)
            self._accept_thread = None

    @staticmethod
    def _close_conn(conn):
        """Shut a socket down and close it. The shutdown aborts a
        send blocked in the connection's writer thread, so closing
        never waits on a client that stopped reading."""
        try:
            conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            conn.close()
        except OSError:
            pass

    # -- accepting clients ----------------------------------------------

    def _accept_loop(self):
        # Capture the listening socket: after stop() closes it, this
        # thread must not re-read self._sock and start accepting on
        # a socket a later start() bound — that would leave two
        # accept loops racing on the new socket.
        sock = self._sock
        while not self._stop.is_set():
            try:
                conn, _addr = sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(
                target=self._handle_client, args=(conn,), daemon=True
            )
            thread.start()

    def _handle_client(self, conn):
        username = None
        reader = None
        writer = _ClientWriter(conn)
        with self._lock:
            self._writers[conn] = writer
        try:
            reader = conn.makefile("r", encoding="utf-8", errors="replace")
            username = self._handshake(conn, reader)
            if username is None:
                return
            self._broadcast(
                LOBBY, f"* {username} joined #{LOBBY}.", exclude=username
            )
            self._send(
                username,
                f"WELCOME {username}! You are in #{LOBBY}. "
                "Type /help to see commands.",
            )
            for line in reader:
                text = line.rstrip("\r\n")
                if not text.strip():
                    # A line of only spaces is not a message — don't
                    # broadcast "alice:    " to the whole room.
                    continue
                if text.lstrip().startswith("/"):
                    # Leading spaces don't make it chat: "  /help" is
                    # a command just as "/help" is. The client already
                    # treats a stripped "/quit" as quit, so the server
                    # must agree — otherwise the client waits for a
                    # "Goodbye!" the server never sends. A normal
                    # message keeps its leading spaces (see below).
                    keep_going, username = self._handle_command(
                        username, text.lstrip()
                    )
                    if not keep_going:
                        break
                else:
                    with self._lock:
                        info = self._clients.get(username)
                    if info is None:
                        break
                    self._broadcast(
                        info["room"], f"{username}: {text}"
                    )
        except (OSError, ValueError):
            # Client disconnected abruptly, or a bad socket — clean up.
            pass
        finally:
            if username is not None:
                self._unregister(username, conn)
            # Let the writer finish sending anything already queued
            # (notably the "Goodbye!" reply to /quit) before the
            # socket is closed — closing first would lose it. A
            # client that never reads makes this wait the full
            # timeout, but that only delays its own disconnect.
            writer.flush(timeout=2.0)
            writer.stop()
            with self._lock:
                self._writers.pop(conn, None)
            if reader is not None:
                try:
                    reader.close()
                except OSError:
                    pass
            self._close_conn(conn)

    # -- handshake and registration --------------------------------------

    def _handshake(self, conn, reader):
        """Ask for a username until the client gives a valid, free one.

        Returns the username, or None if the client disconnected.
        """
        while True:
            self._send_raw(
                conn,
                "USERNAME: Enter a username "
                "(letters, digits, _ or -, 1-20 chars):",
            )
            line = reader.readline()
            if not line:
                return None
            name = line.strip()
            if not USERNAME_RE.match(name):
                self._send_raw(
                    conn,
                    "ERROR: Usernames are 1-20 chars: "
                    "letters, digits, _ or -.",
                )
                continue
            # Usernames are unique case-insensitively: "Alice" and
            # "alice" must not both be online, because /msg resolves
            # its target case-insensitively and would be ambiguous.
            with self._lock:
                if self._stop.is_set():
                    # The server stopped while this client was still
                    # choosing a name (stop() already closed its
                    # socket; this line may already have been read).
                    # Refuse the registration so nobody can join a
                    # stopped server.
                    return None
                if any(
                    taken_name.lower() == name.lower()
                    for taken_name in self._clients
                ):
                    taken = True
                else:
                    taken = False
                    self._clients[name] = {"conn": conn, "room": LOBBY}
                    self._rooms.setdefault(LOBBY, set()).add(name)
            if taken:
                self._send_raw(conn, "ERROR: That username is taken.")
                continue
            return name

    def _unregister(self, username, conn=None):
        """Remove a user and tell their room they left. Safe to call twice.

        When conn is given, only remove the entry if it still belongs
        to that connection: after a restart, a new client may already
        have re-registered the same username while this connection's
        handler thread was still cleaning up, and removing the new
        user's entry would silently disconnect them.
        """
        with self._lock:
            info = self._clients.get(username)
            if info is None:
                return
            if conn is not None and info["conn"] is not conn:
                return
            info = self._clients.pop(username)
            room = info["room"]
            members = self._rooms.get(room)
            if members is not None:
                members.discard(username)
                if not members and room != LOBBY:
                    del self._rooms[room]
        self._broadcast(room, f"* {username} left the room.", exclude=username)

    # -- commands ---------------------------------------------------------

    def _handle_command(self, username, text):
        """Run one /command. Returns (keep_going, current_username)."""
        parts = text.split(None, 1)
        cmd = parts[0].lower()
        arg = parts[1].strip() if len(parts) > 1 else ""

        if cmd == "/quit":
            self._send(username, "Goodbye!")
            return False, username

        if cmd == "/help":
            for line in HELP_LINES:
                self._send(username, line)
            return True, username

        if cmd == "/rooms":
            with self._lock:
                rooms = sorted(
                    (name, len(members))
                    for name, members in self._rooms.items()
                )
            self._send(username, "Rooms:")
            for name, count in rooms:
                word = "user" if count == 1 else "users"
                self._send(username, f"  #{name} ({count} {word})")
            return True, username

        if cmd == "/users":
            with self._lock:
                info = self._clients.get(username)
                if info is None:
                    return False, username
                names = sorted(self._rooms.get(info["room"], set()))
                room = info["room"]
            self._send(username, f"Users in #{room}: {', '.join(names)}")
            return True, username

        if cmd == "/join":
            return self._join_room(username, arg)

        if cmd == "/msg":
            return self._send_private(username, arg)

        if cmd == "/me":
            return self._send_action(username, arg)

        if cmd == "/nick":
            return self._change_nick(username, arg)

        self._send(username, f"Unknown command: {cmd}. Type /help for a list.")
        return True, username

    def _join_room(self, username, room):
        # Room names are case-insensitive: "/join Python" and
        # "/join python" are the same room, so two spellings of one
        # name never split people into rooms that can't see each other.
        room = room.lower()
        if not ROOM_RE.match(room):
            self._send(
                username,
                "ERROR: Room names are 1-30 chars: letters, digits, _ or -.",
            )
            return True, username
        with self._lock:
            info = self._clients.get(username)
            if info is None:
                return False, username
            old_room = info["room"]
            if old_room == room:
                already_there = True
            else:
                already_there = False
                info["room"] = room
                old_members = self._rooms.get(old_room)
                if old_members is not None:
                    old_members.discard(username)
                    if not old_members and old_room != LOBBY:
                        del self._rooms[old_room]
                self._rooms.setdefault(room, set()).add(username)
        if already_there:
            self._send(username, f"You are already in #{room}.")
            return True, username
        self._broadcast(old_room, f"* {username} left the room.", exclude=username)
        self._broadcast(room, f"* {username} joined #{room}.", exclude=username)
        self._send(username, f"You joined #{room}.")
        return True, username

    def _send_private(self, username, arg):
        parts = arg.split(None, 1)
        if len(parts) < 2:
            self._send(username, "Usage: /msg <user> <text>")
            return True, username
        target, message = parts
        # Usernames are matched case-insensitively: "/msg ALICE"
        # reaches Alice, just as "/join Python" reaches #python.
        # Resolve the spelling the user actually registered under so
        # the echoes show the real name, and so DMing yourself under
        # a different case is still caught as a self-DM.
        with self._lock:
            actual = next(
                (name for name in self._clients
                 if name.lower() == target.lower()),
                None,
            )
        if actual is None:
            self._send(username, f"No user named {target}.")
            return True, username
        if actual == username:
            self._send(username, "You can't send a private message to yourself.")
            return True, username
        # Send through _send, not the raw socket: if the target's
        # connection died a moment ago, the send fails silently
        # instead of raising OSError and disconnecting the sender.
        self._send(actual, f"[DM from {username}] {message}")
        self._send(username, f"[DM to {actual}] {message}")
        return True, username

    def _send_action(self, username, action):
        # "/me waves" is an action, broadcast to the sender's room
        # like a normal message but in third person: "* alice waves".
        if not action:
            self._send(username, "Usage: /me <action>")
            return True, username
        with self._lock:
            info = self._clients.get(username)
            if info is None:
                return False, username
            room = info["room"]
        self._broadcast(room, f"* {username} {action}")
        return True, username

    def _change_nick(self, username, new_name):
        if not USERNAME_RE.match(new_name):
            self._send(
                username,
                "ERROR: Usernames are 1-20 chars: letters, digits, _ or -.",
            )
            return True, username
        if new_name.lower() == username.lower():
            self._send(username, f"You are already known as {username}.")
            return True, username
        # Same rule as the handshake: a rename must not collide with
        # another user under a different case ("BOB" vs "bob"), since
        # /msg resolves its target case-insensitively.
        with self._lock:
            if any(
                taken_name.lower() == new_name.lower()
                for taken_name in self._clients
            ):
                taken = True
            else:
                taken = False
                info = self._clients.pop(username, None)
                if info is None:
                    return False, username
                room = info["room"]
                self._clients[new_name] = info
                members = self._rooms.get(room)
                if members is not None:
                    members.discard(username)
                    members.add(new_name)
        if taken:
            self._send(username, "ERROR: That username is taken.")
            return True, username
        self._broadcast(
            room, f"* {username} is now known as {new_name}.", exclude=new_name
        )
        self._send(new_name, f"You are now known as {new_name}.")
        return True, new_name

    # -- sending ----------------------------------------------------------

    def _send(self, username, message):
        """Send a message to one user. A client that is too slow to
        read is disconnected instead of blocking the sender."""
        with self._lock:
            info = self._clients.get(username)
            if info is None:
                return
            conn = info["conn"]
        if not self._send_raw(conn, message):
            self._drop_slow_client(username, conn)

    def _broadcast(self, room, message, exclude=None):
        """Send a message to everyone in a room. A client that is too
        slow to read is disconnected instead of stalling the sender;
        a dead client's own handler thread removes it on disconnect."""
        with self._lock:
            recipients = [
                (name, self._clients[name]["conn"])
                for name in self._rooms.get(room, set())
                if name != exclude and name in self._clients
            ]
        for name, conn in recipients:
            if not self._send_raw(conn, message):
                self._drop_slow_client(name, conn)

    def _drop_slow_client(self, username, conn):
        """Disconnect a client that stopped reading: shutting the
        socket down aborts its writer thread's blocked send, and its
        own handler thread then sees the disconnect and unregisters
        it. Safe to call for a client that is already gone."""
        self._close_conn(conn)

    def _send_raw(self, conn, message):
        """Enqueue one message on the connection's writer thread.

        Returns True if the message was queued. Returns False if the
        client is not reading (its queue is full) or has no writer
        (a connection that was never registered, e.g. a stale entry).
        The caller should drop a client that returns False rather
        than block on its socket — one slow reader must never freeze
        the sender's handler thread or anyone else's messages."""
        with self._lock:
            writer = self._writers.get(conn)
        if writer is None:
            return False
        return writer.send(message)


def main():
    parser = argparse.ArgumentParser(
        description="Multithreaded TCP chat server."
    )
    parser.add_argument(
        "--host",
        default=DEFAULT_HOST,
        help="Address to listen on (default: %(default)s). "
        "Use 0.0.0.0 to accept connections from your local network.",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=DEFAULT_PORT,
        help="Port to listen on (default: %(default)s). Use 0 for a free port.",
    )
    args = parser.parse_args()
    ChatServer(args.host, args.port).serve_forever()


if __name__ == "__main__":
    main()
