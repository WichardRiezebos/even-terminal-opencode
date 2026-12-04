# Answering OpenCode questions on the Even G2

## What works

The bridge supports **one built-in OpenCode question with one set of selectable
choices**. If you see the question text but no choices on the G2, return to the
Even Terminal session list and reopen the same session. Select an option from
the card. You do not need to re-pair.

This worked on a physical G2 against a real OpenCode form: selecting **Blue**
after reopening recorded the answer in OpenCode. The bridge acknowledged it
after OpenCode accepted it and removed the answered card from replay.
Permission cards are a separate flow and were observed working without
reopening.

## Why reopening may be needed

An already-open bridge event stream received the question as soon as OpenCode
created it, but the G2 showed only its text until the session was reopened. In
an isolated follow-up, the bridge sent the legacy **Agent asks** notification
immediately before the question. The notification appeared, but the choices
still required reopening. We did not ship that change.

This points to how the Even Terminal client presents live question cards. It
does not prove that every client version behaves this way or that there is no
other supported way to open the chooser. An isolated R1 voice test captured
neither an answer nor a regular prompt before it expired, so it did not
establish a voice workaround.

## Limits

- **No separate note field.** The built-in OpenCode question tool returns the
  selected answers. OpenChamber’s note-enabled question cards use a separate
  reply mechanism. The [official Even Terminal package README](https://www.npmjs.com/package/@evenrealities/even-terminal)
  also says free-text answers require matching phone app and glasses firmware
  changes. Use a note-enabled card in OpenChamber when a note is required.
- **No multi-select, multi-question or custom free-text answers** on the
  bridge’s current OpenCode form path. Answer those in OpenChamber.
- **No recovery of questions missed during a bridge restart.** If a pending
  question does not appear after reopening, check OpenChamber or ask for the
  question again.

## How the bridge matches replies

The G2 was observed sending a session ID and an answer map, without a question
ID. The bridge adds a short reference to the question text and header so that a
late selection cannot answer a different question with identical wording.
The option labels stay unchanged.

For a supported [OpenCode session form](https://opencode.ai/docs/api), the
bridge validates the reference and selected option, then sends the form reply
only to the runtime that issued it. A stale or ambiguous reply is not forwarded
to another form. If the card cannot be answered on the G2, use OpenChamber
instead of trying to change the reference.
