# Conversation points: how one is taken, what holds it, and how it reaches the next turn

For whoever changes `PutConversationCommand`, `ThePointTheQuestionWasAskedAt` or
`ForkConversationCommand`.

References here are to method names, not line numbers: numbers rot at the first rename.

## 1. What counts as state

A conversation is a tree of documents: the root `chats/42` plus a document per tool call that
turned out to be an agent of its own, recursively. A sub-conversation's id is
`{parent}/{call name}/{hash of the parameters}`, where the hash comes from
`AttachmentsStorageHelper.CalculateHash`: Blake2 in base64, 44 characters, with slashes and `+`
inside it and `=` at the end
(`chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=`). The hash is stable on purpose:
the same call with the same parameters continues the same sub-conversation. The state of a
conversation is the state of all those documents at once, which is why a point cannot be a message
number: a number describes one document, and what has to be restored is a tree.

Nothing holds the shape of that tree in one place. The root names its sub-conversations in
`SubConversationIds`, each of those names its own in the same field, and the only way to see the
whole of it is to walk down: read the root, take the ids it names, read each of those, take the ids
they name, and so on. Every part of the mechanism that has to see the tree — the turn, a fork, a
rewind — walks it that way.

Each state of a document is held by a revision, and a revision is named by a **key** —
`RevisionsStorage.GetRevisionTokenKey` from the change vector, 32 characters of base64url. A token
is a concatenation:

```
{conversation id}.{root key}{sub-conversation key}{sub-conversation key}…
```

There is exactly one dot in a token, between the id and the block of keys; the keys themselves are
concatenated with no separator, because each is exactly 32 characters and the block is cut by
length. Parsing splits at the **last** dot: a conversation id may contain a dot, base64url may
not. The root is always the first key. `SnapshotToken.Build` is pure string concatenation,
`SnapshotToken.Parse` is the split; there is no logic in either.

## 2. The order inside a turn

This is the heart of it. The order is not arbitrary, and the steps cannot be swapped. This is a
conversation created with `SnapshotEachTurn`, in a database whose revisions configuration covers
the conversations collection; without either, no point is taken.

1. **A request arrives, and it carries the turn's question** *(no transaction yet)*.
2. **The sub-conversations' versions are read before this turn writes anything** *(the request's
   read transaction)*. `InitializeDocumentAsync` walks down from the conversation through
   `SubConversationIds` and keeps in memory the change vector of every sub-conversation it owns
   (`TheTreeAsTheTurnBeforeLeftIt`). Those versions are what the turn before left, and they are the
   state the question being answered is asked at. The root is not among them: its version is read in
   the persist, from storage.
3. **Sub-agents write their own documents** *(each in its own transaction, committed before ours and
   not rolled back with it)*. Their turn runs inside ours, so from here on the live sub-conversations
   hold this turn's work — which is why step 2 had to come first. Each of those writes leaves a
   revision of its own.
4. **The token is assembled** *(the turn's write transaction, `PutConversationCommand.ExecuteCmd`)*.
   `ThePointTheQuestionWasAskedAt.Of` turns versions into keys: the root's from the version still
   stored — this turn has not written it yet — and each sub-conversation's from the version kept at
   step 2. The whole step is a read: a key is derived from a change vector, and
   `GetRevisionTokenKey` says whether a revision answers to it.
5. **The token is written onto the question** *(the turn's write transaction)* —
   `PutThePointWhereTheQuestionIs`, if the token came together at all. If it did not, the turn is
   written as it is, simply without a point: that question cannot be come back to later, and the
   refusal says so.
6. **History documents are written** *(the turn's write transaction)* — the copies trimming made
   while the turn was still talking to the model, and sometimes more than one: trimming is checked
   after every round. They matter here because trimming can cut the very question this turn is
   stamping, and then the only copy of it is the one in history: so each copy that holds that
   question is given the same token, and their ids — `ConversationHistory/…$chats/42` — go into
   `LinkedConversations`, which is how a reader finds them.
7. **The root is written** *(the turn's write transaction, last)*, with the token on the question
   and against the version the turn was built on: nothing of this turn has touched the document, so
   an ordinary concurrency check is the whole guard, and a conversation that moved under us is a
   `ConcurrencyException` rolling the transaction back whole. That write leaves the revision the
   **next** question will name.

A turn is usually one request, but not always. Its question is always in the first of them — there
is no turn without a question, and no second question inside one. When the model asks for something
only the caller can do, the turn goes back unfinished and the result arrives in a further request of
the same turn. Those carry no question, so they run steps 2, 3, 6 and 7 and skip 4 and 5: the token
belongs to the question. Section 8 shows one.

The invariant this holds: **the point on question N names the tree as the request found it** — the
root as it still stands in storage, the sub-conversations as they stood before anything of this turn
was written. When the turn before was the last thing to touch them, which is the ordinary case, that
is the state at the end of turn N−1.

## 3. Who writes the revisions

A key resolves only through a revision, so the revisions are the whole memory of the mechanism.
They are the ones the database's own configuration writes: the turn's write of the root leaves the
root's, each sub-agent's write leaves its sub-conversation's, and a rewind's writes leave revisions
of what they put back. The point only reads.

A conversation keeps points only if the database keeps revisions of `@conversations`. Where it does
not, `GetRevisionTokenKey` answers nothing, no token comes together, and the refusal on the way back
says so. The first question is the exception: what stands before it is the opening, which no
revision ever held, so its point is the empty token either way.

Four consequences follow:

- **the retention depth is how far back a conversation can be taken.** `MinimumRevisionsToKeep` and
  `MinimumRevisionAgeToKeep` decide when the revision a point names is evicted, and a point lives
  exactly as long as its revisions. Nothing clears the token when they go: the question still reads
  as one that carries a point, and the refusal comes when it is used;
- **a rewind spends one of the revisions the policy keeps.** It undoes a turn by writing the old
  state back, not by erasing anything, and that write leaves a revision like any other. The
  conversation then holds one revision more, and a policy that caps them drops the oldest. And it
  cannot write without leaving one: every later question has to name the state it put back, and only
  a revision can be named. The root would recover by itself — the next turn writes it anyway —
  but a sub-conversation is written only when its tool is called again, which may be never, so every
  question after the rewind would go without a point for as long as that lasted;
- **a write that leaves no revision breaks the chain.** `ShouldVersionDocument` makes none when the
  content has not changed, and a write arriving by replication is versioned at its source; either
  way the change vector moves. The version the next question would be named by is then held by
  nothing, and that question goes without a point. One such write costs one question, the turn after
  writing something different and picking the chain up again. The turn's own write is the exception:
  a turn carrying attachments ends by writing the document a second time, and when the attachment
  set has not changed that write is content-equal — so a client re-sending the same file every turn
  leaves every question without a point;
- **anything that deletes revisions deletes points with them**, `DeleteRevisionsOperation` included.

## 4. Why the walk distrusts `SubConversationIds`

It is an ordinary field of the document, so anything at all can be written into it, by hand in
Studio included. The walk takes it as untrusted input: whatever is in that list, it must not leave
the conversation, must not loop, and must not kill the process. Hence three guards.

- **An id that does not lie under the root is skipped** — it has to start with the conversation's
  id followed by `/`. A document the conversation does not own is not part of its state, and
  naming it in a token would have a rewind write over it.
- **An id already seen, and the conversation's own id, are skipped.** The list can hold a
  duplicate, a cycle, or the conversation itself, and the walk follows the live tree, so without
  this it would go round forever.
- **Depth is guarded by `RuntimeHelpers.EnsureSufficientExecutionStack`**, before each level. A
  stack overflow cannot be caught in .NET and takes the process with it; this throws an ordinary
  exception instead, and the request fails while the server lives on.

## 5. Where the state is kept

In two places, both of them the database's own: the change vector each document stands at, and the
revisions that hold the versions it stood at before. A key is derived from a version, so a token is
built out of those two, and the only thing the conversation keeps is the finished token, on the
question it belongs to.

The token cannot be kept ready instead of built. A key is derived from the document's change vector,
and writing the token into the document moves that change vector — a key kept on the root would
always name the version standing before itself.

## 6. A conversation, turn by turn

`chats/42` through five turns, one sub-conversation, no trimming. Keys are made up but
of the real length: 32 characters of base64url. Only what changes is shown; `Agent`, `Parameters`,
`TotalUsage` and the rest are left out. Green is what the turn brought.

**After turn 1.** The opening is `seq 1`–`2`; it appeared when the conversation was created. Turn 1
added question `seq 3` and everything the agent did to answer it, the sub-conversation among it —
created in this very turn, three messages in it. Here is the whole document:

```json
{
    "Agent": "support",
    "Parameters": { "customerId": { "Value": "42", "SendToModel": true } },
    "Messages": [
        { "role": "system",    "seq": 1, "content": "You are a support agent…" },
        { "role": "user",      "seq": 2, "opening": true, "content": "AI Agent Parameters:\ncustomerId = 42\r\n" },
        { "role": "user",      "seq": 3, "snapshotToken": "", "content": "where is my order?" },
        { "role": "assistant", "seq": 4, "tool_calls": [ { "id": "call_1" } ] },
        { "role": "tool",      "seq": 5, "tool_call_id": "call_1", "content": "{\"orderId\":\"orders/7\"}" },
        { "role": "assistant", "seq": 6, "content": "Order orders/7 is packed." }
    ],
    "LinkedConversations": [],
    "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
    "LastMessageSeq": 6,
    "SnapshotEachTurn": true
}
```

The token on the first question is empty: there was no root at all when the point was taken, so no
revision holds the state before it. The sub-conversation is not named either — the walk at the
start of the turn did not see it, because it did not exist yet. The sub-agent's own write left its
first revision, `Pb4k…eU3t`, three messages.

**After turn 2.** Question `seq 7` got a token: the key of the revision turn 1's write left on the
root, and `Pb4k…eU3t`, the key for the version the start of turn 2 found the sub-conversation at.
The tool was called again, the sub-conversation has five messages now, and that write leaves
`Tz8r…nTwD`.

```diff
 {
     "Messages": [
         "… seq 1–6 unchanged …",
+        { "role": "user",      "seq": 7,  "content": "when will it arrive?",
+          "snapshotToken": "chats/42.9mQ2xT1pL8aZc4Rb7HnW0yUdKs6_jQvKPb4kR7mY2wQ9sX1cJvN5tG0hLd8_eU3t" },
+        { "role": "assistant", "seq": 8,  "tool_calls": [ { "id": "call_2" } ] },
+        { "role": "tool",      "seq": 9,  "tool_call_id": "call_2", "content": "{\"eta\":\"2026-12-24\"}" },
+        { "role": "assistant", "seq": 10, "content": "24 December." }
     ],
     "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
-    "LastMessageSeq": 6,
+    "LastMessageSeq": 10,
     "SnapshotEachTurn": true
 }
```

**After turn 3.** The tool was not called, so the sub-conversation did not change and no revision
of it appeared. The root still stands at the version turn 2's write left, which is held by the
revision `Hs5n…fJqE`; that key, with `Tz8r…nTwD`, is the token on `seq 11`.

```diff
 {
     "Messages": [
         "… seq 1–10 unchanged …",
+        { "role": "user",      "seq": 11, "content": "will you send an invoice?",
+          "snapshotToken": "chats/42.Hs5nD2vK8tL4mZ1bYw7cQ0gRXp3-fJqETz8rM3qN6yB1kW7fPs0aHc4XRj9-nTwD" },
+        { "role": "assistant", "seq": 12, "content": "Sent it by mail." }
     ],
     "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
-    "LastMessageSeq": 10,
+    "LastMessageSeq": 12,
     "SnapshotEachTurn": true
 }
```

**After turn 4 — why the versions are read before the turn writes.** Here the tool is called again,
and the order inside the turn is what matters: the sub-agent writes its own document **before** the
root reaches the persist. By the time the token is assembled the live sub-conversation already has
seven messages and stands at a version no question was ever asked at, held by the revision
`Wn2j…zLeG`. The token takes `Tz8r…nTwD` instead — the key for the version read at the start of
turn 4, which is where turn 3 left it.

```diff
 {
     "Messages": [
         "… seq 1–12 unchanged …",
+        { "role": "user",      "seq": 13, "content": "change the delivery address",
+          "snapshotToken": "chats/42.Vd6pK3zR9cH1xM4tLb7wQ0sNYf2-gJuTTz8rM3qN6yB1kW7fPs0aHc4XRj9-nTwD" },
+        { "role": "assistant", "seq": 14, "tool_calls": [ { "id": "call_3" } ] },
+        { "role": "tool",      "seq": 15, "tool_call_id": "call_3", "content": "{\"address\":\"updated\"}" },
+        { "role": "assistant", "seq": 16, "content": "The address is updated." }
     ],
     "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
-    "LastMessageSeq": 12,
+    "LastMessageSeq": 16,
     "SnapshotEachTurn": true
 }
```

**After turn 5 — the same key, and now it is the right one.** The tool was not called. The token on
`seq 17` carries `Wn2j…zLeG`, the very revision that was too new for question `seq 13`. For
question `seq 17` it is exactly right: that is the sub-conversation as this question found it.

```diff
 {
     "Messages": [
         "… seq 1–16 unchanged …",
+        { "role": "user",      "seq": 17, "content": "thanks — and the receipt?",
+          "snapshotToken": "chats/42.Jr9tB4nW6kY2mD8xQs5cV1fPZg3-hNaLWn2jS8dF5rT3yB6kPq1vX9aCHm4_zLeG" },
+        { "role": "assistant", "seq": 18, "content": "The receipt is attached." }
     ],
     "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
-    "LastMessageSeq": 16,
+    "LastMessageSeq": 18,
     "SnapshotEachTurn": true
 }
```

The sub-conversation's revisions have lined up like this:

| revision | what is in it | what left it |
|---|---|---|
| `Pb4k…eU3t` | 3 messages | the sub-agent's write inside turn 1 |
| `Tz8r…nTwD` | 5 messages | the sub-agent's write inside turn 2 |
| `Wn2j…zLeG` | 7 messages | the sub-agent's write inside turn 4 — the middle of that turn, for the root |

Had the point been inferred from this history — "take the newest" — question `seq 13` would have
been given `Wn2j…zLeG`, and coming back to it would restore the sub-conversation with the work of
the very turn being undone. The change vector read before the turn wrote anything is what puts
`Tz8r…nTwD` in the token instead: it is the state question `seq 13` was asked at.

That is the ordinary case: a sub-agent is written in the middle of the turn, so by the time the
point is taken its newest revision is always one request too new for the question being asked.

Read the tokens as a column: each question's token carries the sub-conversation's revision as the
turn **before** left it, while that turn leaves the next one. Turns 3 and 4 share a key — the tool
was not called in turn 3, so both found the sub-conversation where turn 2 had left it; turn 4 is
where the live document and the token diverge most; turn 5 is where the key that had been too new
became the right one.

The sub-agent's conversation `chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=` after
turn 2 — five messages — is a conversation like any other but for one thing: it has no points, no
flag, and not one of its messages carries a `snapshotToken`. The flag does not descend, and there
is nothing for a point of its own to be good for: a sub-conversation is come back to as part of its
root's tree, named by the root's token, never on its own.

```json
{
    "Agent": "search",
    "Messages": [
        { "role": "system",    "seq": 1, "content": "You find orders…" },
        { "role": "user",      "seq": 2, "content": "order of customer 42" },
        { "role": "assistant", "seq": 3, "content": "orders/7" },
        { "role": "user",      "seq": 4, "content": "delivery date for orders/7" },
        { "role": "assistant", "seq": 5, "content": "2026-12-24" }
    ],
    "SubConversationIds": []
}
```

## 7. How the state reaches the next turn

Nothing is handed from one turn to the next. The request reads the sub-conversations' versions at
step 2 and the root's at step 4, resolving all of them into keys there; in between those versions
live in memory, and between two turns they live nowhere in particular — they are simply what the
documents stand at.

Per sub-conversation, at step 4:

- **a revision holds that version** — its key goes into the token: the state as of the question;
- **the document is gone, or this turn is the one that created it** — the walk at step 2 did not
  see it either way, so the token does not name it, and coming back to that question deletes it.
  That is what the question saw: a branch that had expired, or one that did not exist yet;
- **no revision names it** — the collection keeps none, a retention policy removed the one that
  did, or it is stored in the older naming format. Then no point is taken at all, and the log says
  which document could not be named. Leaving it out of the token instead would have a rewind
  **delete** it, a silent loss, where a question without a point is a refusal the caller can see.
  The same holds for the root.

One case gives no warning at all. The turn's own write of the root, at step 7, leaves a revision of
the root, and a policy that caps them then drops the root's oldest — which can be the one the token
named at step 4. The key resolved when the token was built and names nothing by the time the same
transaction commits: the point is born dead, and the refusal comes only when someone uses it.

So in the token the root is the version the turn has not yet overwritten, and the sub-conversations
are the versions the request found them at — the end of turn N−1 whenever the turn before was the
last to touch them.

They can come from two moments, though, and one case does it silently. A turn that failed after its
sub-agents had written leaves them where it put them — their writes commit on their own and are not
rolled back with it — while the root goes back to where it stood. The next question is then named by
a root from the end of the turn before last and by sub-conversations from the middle of the turn
that failed; both keys resolve, so nothing refuses. Coming back to that question restores a tree
that never stood that way, with the sub-conversations a turn ahead of the root. The turn after it
sets the pair straight again, since what it captures is what the failed turn left.

## 8. Special cases

### A request with no question

The conversation was waiting on a call left open for the application, and this request answers it
rather than asking anything — `TheTurnIsWaitingOnAnOpenCall` settles that, and
`_thePointGoesOnMessage` is never set. It writes the conversation like any other request, and that
write leaves a revision like any other, but it takes no point: a token belongs to a question.
Without this the next question would be named by a state from the middle of the previous turn.

#### Example: a turn parked on an action

Turn 6 opens with a question, and the model asks for an action the server cannot carry out — a
confirmation from the user. The turn's first request does carry the question, so it takes the point
and writes the token; there the turn stops, with the call left open:

```diff
 {
     "Messages": [
         "… seq 1–18 unchanged …",
+        { "role": "user",      "seq": 19, "content": "cancel the order",
+          "snapshotToken": "chats/42.Qd4vN7sB2mK9xR3tLf6wY0pJ-aZcHg1EWn2jS8dF5rT3yB6kPq1vX9aCHm4_zLeG" },
+        { "role": "assistant", "seq": 20, "tool_calls": [ { "id": "call_4" } ] }
     ],
+    "OpenActionCalls": { "call_4": { "Name": "ConfirmWithUser", "ToolId": "call_4",
+        "Arguments": "{\"orderId\":\"orders/7\"}", "Type": "UserAction" } },
-    "LastMessageSeq": 18,
+    "LastMessageSeq": 20,
     "SnapshotEachTurn": true
 }
```

The application asks the user and sends the result back — into the same conversation, with no
question. That request continues the same turn: the model takes the confirmation, checks the order
with the sub-agent and answers. It writes no token, and the sub-conversation it called is left in a
state no question has been asked at — the next one will be the first.

```diff
 {
     "Messages": [
         "… seq 1–20 unchanged …",
+        { "role": "tool",      "seq": 21, "tool_call_id": "call_4", "content": "{\"confirmed\":true}" },
+        { "role": "assistant", "seq": 22, "tool_calls": [ { "id": "call_5" } ] },
+        { "role": "tool",      "seq": 23, "tool_call_id": "call_5", "content": "{\"status\":\"cancelled\"}" },
+        { "role": "assistant", "seq": 24, "content": "The order is cancelled." }
     ],
-    "OpenActionCalls": { "call_4": { "Name": "ConfirmWithUser", "ToolId": "call_4",
-        "Arguments": "{\"orderId\":\"orders/7\"}", "Type": "UserAction" } },
+    "OpenActionCalls": {},
-    "LastMessageSeq": 20,
+    "LastMessageSeq": 24,
     "SnapshotEachTurn": true
 }
```

Nothing in either document shows where the state went — that is the whole idea — so here is what
the two requests of turn 6 left behind:

| the request | the point it took | the sub-conversation's revision after it |
|---|---|---|
| the first, carrying question `seq 19` | the revision turn 5's write left on the root, plus `Wn2j…zLeG` | `Wn2j…zLeG`, unchanged — the tool was not called |
| the second, carrying the action's result | none: no question, no point | `Yb7m…E-a3G`, left by the sub-agent's write |

Turn 6 has one point, on `seq 19`, written by the first request. The second added four messages and
no point, and the next question's point will name `Yb7m…E-a3G` — the sub-conversation as the second
request left it. Both requests wrote the conversation, though, so both left a revision of the root:
a turn parked on an action costs a revision per request rather than per turn, and under a capped
policy it works through the kept ones that much faster.

### The first question

There is no root yet, and the point is an empty string. An empty token means "the opening": the
reader and the rewind assemble it from the live document by cutting the questions away, because no
revision holds that state. `null`, by contrast, means "the point could not be taken" and leads to a
refusal — the two values must be kept apart.

#### Example: coming back to the first question

The opening is never named directly: a rewind names a question, and neither of the messages the
conversation opens with is one. `TokenOf` turns `seq 2` down by the `opening` flag it carries, and
`seq 1` for not being the user's at all. The opening is where naming the **first** question lands.

`RewindConversationAsync("chats/42", 3, …)`, against the conversation of section 6 as turn 5 left
it. The token on `seq 3` is `""`, so the set of revisions is empty and none is raised at all:
`TakeTheOpeningFromTheSource` reads the live document and cuts it back to what stood before
`seq 3`.

```json
{
    "Agent": "support",
    "Parameters": { "customerId": { "Value": "42", "SendToModel": true } },
    "Messages": [
        { "role": "system", "seq": 1, "content": "You are a support agent…" },
        { "role": "user",   "seq": 2, "opening": true, "content": "AI Agent Parameters:\ncustomerId = 42\r\n" }
    ],
    "LinkedConversations": [],
    "SubConversationIds": [],
    "OpenActionCalls": {},
    "TotalUsage": { "InputTokens": 0, "OutputTokens": 0 },
    "LastMessageSeq": 18,
    "SnapshotEachTurn": true
}
```

What `TakeBackToTheOpening` does, and why each part of it:

- **the messages are cut at the first one numbered `seq 3` or higher** — five turns go at once, and
  with them every token that lay on a question;
- **`SubConversationIds` is emptied, and the documents it named are deleted.** The token names no
  sub-conversation, and at the opening the conversation had none;
- **`LastMessageSeq` is left where it was** — 18 here, so the next question is `seq 19`. A rewind
  to a question restores the document from a revision and the counter goes back with it; this one
  cuts the live document instead, and numbers are not reused: the old `seq 3` still lies in the
  history copies with its token on it, and a second message of that number would be found there;
- **`LinkedConversations` is cleared**, so a reader will not pull the cut messages back out of
  history; the history documents stay where they are and expire under `HistoryExpirationInSec`;
- **`CurrentUsage`, `TotalUsage` and `LastMessageAt` go back too** — nothing had been asked of a
  model yet, and the conversation stands at the moment its last opening message was written. A
  reader is told what the state was, not what the conversation went on to spend;
- **the write is versioned like any other**, so the opening it leaves is a state the next question
  can name.

Two refusals sit next to this one, and they are not the same thing. A conversation that has no
opening at all — one whose first message is already its first question — has nothing standing
before that question, and `TakeBackToTheOpening` says so. And a question carrying no token, where
the point could not be taken when it was asked, refuses from `TokenOf` instead: there the state may
well still exist, but nothing names it.

### The question moved into history

Trimming works inside a turn: `ToHistoryBlittable` copies the conversation whole into a history
document — `ConversationHistory/{etag}-{node}$chats/42`, for instance
`ConversationHistory/0000000000000000019-A$chats/42` — after which the messages are cut out of the
live document. The copy is taken before the messages are touched, when there is no token yet; the
token is written into it afterwards, at step 5 of the order:
`PutThePointWhereTheQuestionIs` puts it on the question in the live document, if it is still
there, and walks every history document, writing the same token into each one that holds that
question. Into several, because each copy holds the conversation whole and a reader stops at
whichever it meets first. What was cut changes nothing in the point: the token names revisions of
the root and the sub-conversations, and those are where they were.

A history document appears only where history is configured: `ToHistoryBlittable` is called when
`reduction.History != null`. Trimming without history makes no copy at all — the cut messages are
simply gone, and the only way back is a point that survived in the live document.

`ConversationPoints.FindTheMessage` looks for it in the live document first, then along
`LinkedConversations` from newest to oldest. Two consequences. First, `LinkedConversations` is part
of the state, and a rewind restores the list along with the document, or the cut messages would be
read back in. Second, a rewind to the opening clears the list, and the history documents stay there
unnamed until they expire under `HistoryExpirationInSec`.

The copy and the revisions its token names keep two different clocks — `HistoryExpirationInSec` for
the one, the retention policy for the others — and nothing holds them in step. A question old
enough to have been trimmed is a question whose revisions are evicted first, so the state where it
is found but cannot be come back to is the ordinary one, not the exotic one.

### A rewind

It restores the documents from the revisions, and its writes are versioned like any other: the
state it puts back is where the next question will be asked, and only a revision of it can be
named. The price is that a rewind spends one of the revisions the policy keeps, and under a shallow
one it pushes out the oldest point the conversation still carries.

#### Example: a rewind to a question that lies in history

The conversation of section 6, taken as far as turn 3, with trimming having taken the first two.
Fields that are beside the point here are omitted.

`chats/42` — the live document, in short:

```json
{
    "Messages": [
        { "role": "system",    "seq": 1,  "content": "You are a support agent…" },
        { "role": "user",      "seq": 2,  "opening": true, "content": "AI Agent Parameters:\ncustomerId = 42\r\n" },
        { "role": "user",      "seq": 11, "snapshotToken": "chats/42.Hs5nD2vK8tL4mZ1bYw7cQ0gRXp3-fJqETz8rM3qN6yB1kW7fPs0aHc4XRj9-nTwD", "content": "will you send an invoice?" },
        { "role": "assistant", "seq": 12, "content": "Sent it by mail." }
    ],
    "LinkedConversations": [ "ConversationHistory/0000000000000000019-A$chats/42" ],
    "SubConversationIds": [ "chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
    "LastMessageSeq": 12
}
```

`ConversationHistory/0000000000000000019-A$chats/42` — the copy trimming took **before** it cut
anything, which is why everything that stood there at the time is in it, the tokens on the
questions included:

```json
{
    "Messages": [
        { "role": "system",    "seq": 1,  "content": "You are a support agent…" },
        { "role": "user",      "seq": 2,  "opening": true, "content": "AI Agent Parameters:\ncustomerId = 42\r\n" },
        { "role": "user",      "seq": 3,  "snapshotToken": "", "content": "where is my order?" },
        { "role": "assistant", "seq": 4,  "tool_calls": [ { "id": "call_1" } ] },
        { "role": "tool",      "seq": 5,  "tool_call_id": "call_1", "content": "{\"orderId\":\"orders/7\"}" },
        { "role": "assistant", "seq": 6,  "content": "Order orders/7 is packed." },
        { "role": "user",      "seq": 7,  "snapshotToken": "chats/42.9mQ2xT1pL8aZc4Rb7HnW0yUdKs6_jQvKPb4kR7mY2wQ9sX1cJvN5tG0hLd8_eU3t", "content": "when will it arrive?" },
        { "role": "assistant", "seq": 8,  "tool_calls": [ { "id": "call_2" } ] },
        { "role": "tool",      "seq": 9,  "tool_call_id": "call_2", "content": "{\"eta\":\"2026-12-24\"}" },
        { "role": "assistant", "seq": 10, "content": "24 December." },
        { "role": "user",      "seq": 11, "snapshotToken": "chats/42.Hs5nD2vK8tL4mZ1bYw7cQ0gRXp3-fJqETz8rM3qN6yB1kW7fPs0aHc4XRj9-nTwD", "content": "will you send an invoice?" }
    ],
    "LinkedConversations": []
}
```

`seq 11` is in both documents: trimming runs inside a turn, after a round with the model, and the
question of that turn was already in the conversation when the copy was taken. It carries the same
token in both, and a reader stops at whichever it meets first.

`RewindConversationAsync("chats/42", 7, …)`, step by step:

1. **Find the token.** `FindTheMessage` does not find `seq 7` among the live messages and walks
   `LinkedConversations` from newest to oldest: in
   `ConversationHistory/0000000000000000019-A$chats/42` `seq 7` is there, and it carries the token
   `chats/42.9mQ2xT1pL8aZc4Rb7HnW0yUdKs6_jQvKPb4kR7mY2wQ9sX1cJvN5tG0hLd8_eU3t`.
2. **Parse it and fetch the revisions.** `SnapshotToken.Parse` gives the conversation id and two
   keys; `GetRevisions` raises the revisions behind them. If even one is missing — a refusal that
   explains the retention policy, and the conversation is left untouched.
3. **Write them back**, in the order the token holds them, which puts the root first and matters to
   nothing. The sub-conversation
   `chats/42/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=` is restored from
   `Pb4kR7mY2wQ9sX1cJvN5tG0hLd8_eU3t` — to three messages, as question `seq 7` found it. Each
   write leaves a revision of the restored state, which is what the next question will be named by.
   Sub-conversations the token does not name are deleted; attachments are replaced by the ones the
   revision carried.
4. **The root comes back whole** — not only the messages: `LastMessageSeq` is 6 again, and
   `LinkedConversations` is **empty** again, since at that moment trimming had not yet happened.
   This write, too, leaves a revision, so the conversation can go on from where the rewind put it —
   at the cost of one more of the revisions the policy keeps.
5. **History documents are not touched.** `ConversationHistory/0000000000000000019-A$chats/42` lies
   there as it lay, but nothing names it any more: the live document holds those messages itself
   again. It goes under `HistoryExpirationInSec`.

The live document after the rewind is exactly `Messages` from `seq 1` to `seq 6` out of that
revision: question `seq 7` and everything after it are gone, while the `""` token on `seq 3` stayed
where it was, so the conversation can still be taken back to its opening.

Exactly one thing was taken from history here — the token. The state comes entirely from the
revisions, and the mechanism knows no such thing as "a rewind partly out of history": history
answers "which token", revisions answer "which state".

### A fork

The original's revisions are no use to the copy, since they name other documents. It does not need
them: the writes that create the copy leave revisions of their own, exactly as a turn's do, and
those are what the first question asked in the copy will name. The cost is a revision per document
of the copy, once.

#### Example: a fork from question `seq 13`

`ForkConversationAsync("chats/42", 13, "copy/1")`, against the conversation of section 6 as turn 5
left it. The copy gets the state question `seq 13` was asked at — `seq 1`–`12` — and the tokens
that lie on the questions inside it come along unchanged. In short, with the fields that are beside
the point here left out:

```json
{
    "Agent": "support",
    "Messages": [
        { "role": "user", "seq": 3,  "snapshotToken": "", "content": "where is my order?" },
        "… seq 4–6 …",
        { "role": "user", "seq": 7,  "snapshotToken": "chats/42.9mQ2xT1pL8aZc4Rb7HnW0yUdKs6_jQvKPb4kR7mY2wQ9sX1cJvN5tG0hLd8_eU3t", "content": "when will it arrive?" },
        "… seq 8–10 …",
        { "role": "user", "seq": 11, "snapshotToken": "chats/42.Hs5nD2vK8tL4mZ1bYw7cQ0gRXp3-fJqETz8rM3qN6yB1kW7fPs0aHc4XRj9-nTwD", "content": "will you send an invoice?" },
        "… seq 12 …"
    ],
    "SubConversationIds": [ "copy/1/Search/Cg0qHLuDVvOxcIvQJfdCVn9b7p4sNIiH21Vz+Gc1Q/E=" ],
    "LastMessageSeq": 12
}
```

Three things to notice.

- **The sub-conversation came over under the copy's id** — `copy/1/Search/…` — restored from
  `Tz8r…nTwD`, five messages, as question `seq 13` found it. Writing it gave the copy a revision of
  its own: `Fp3xQ8mL5tV2nR7dKc0wY4sJbZ9-kQ7v`.
- **The copy's root was written too**, and that write left its own revision. The first question
  asked in `copy/1` names it, along with `Fp3x…kQ7v` — the copy's own tree, named by the copy's own
  revisions.
- **The inherited tokens still say `chats/42`.** `seq 7` and `seq 11` name the original's
  revisions, and they are not rewritten. A rewind inside the copy to `seq 7` raises
  `9mQ2…jQvK` and `Pb4k…eU3t` out of `chats/42`'s revisions and writes them back under the copy's
  ids (`AdjustId`, `AdjustDocumentIds`) — which is how a copy can be taken further back than the
  point it was forked at, for as long as the original's revisions live.

### Reading at a point

`GetConversationMessagesAsync` with a `Seq` is the one thing done with a point that changes nothing:
it answers with the conversation as that question found it. The token is found the way a rewind
finds it — the live document first, then the history copies — but what comes back is assembled
rather than written. Three things follow.

Only one revision of the token is raised, and it is read rather than restored. `TheSnapshotRevision`
walks the keys and stops at the one that maps onto the conversation asked for; for an inherited
point that means matching the original's ids against the copy's with `AdjustId`, and then rewriting
the content with `AdjustDocumentIds`, so that a reader of the copy is shown the copy's own
sub-conversations. A key that resolves to nothing stops the read with a refusal naming it, rather
than quietly answering with less.

An empty token has no revision to read, so the opening is rebuilt from the live document with
`TakeBackToTheOpening` — the same cut the rewind makes, performed on a copy that is never written.
A sub-conversation read at that point gets nothing at all: only a conversation's own live document
holds its opening.

Paging reads from the revision and from the history documents at once: `LinkedConversations` is
chronological, so the range of copies that can hold a page is found by binary search and the
messages of a page may come from several documents. A message found in more than one of them is
taken once, by its number, and the page is ordered by timestamp and then by number, so that
messages written in one transaction keep the order the conversation holds them in.
