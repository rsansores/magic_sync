-- The sync engine: a replica's side, version 5. A copy of an upload the
-- transport still holds is not sent again, and one it no longer holds goes
-- again less and less often while the server does not answer.
--
-- `receipt`: what the transport named the message that carried the note's
-- last send, when it names messages (`Uplink::send`), to be asked whether it
-- still holds it (`Uplink::holds`). `resends`: how many times the note went
-- again as it was, which doubles its wait before the next. `due_at`: when, in
-- unix milliseconds by the replica's clock, the note goes again unless the
-- server answered; a note this step finds sent goes again `resend_after`
-- after its last send, as before. `prior_upload` and `prior_sent`: the number
-- and the writes of the send before the last, when the last went again as it
-- was: the answer to that earlier send forgets the note too, unless the row
-- was written since.
ALTER TABLE sync_notes ADD COLUMN receipt INTEGER;
ALTER TABLE sync_notes ADD COLUMN resends INTEGER NOT NULL DEFAULT 0;
ALTER TABLE sync_notes ADD COLUMN due_at INTEGER;
ALTER TABLE sync_notes ADD COLUMN prior_upload INTEGER;
ALTER TABLE sync_notes ADD COLUMN prior_sent INTEGER;

CREATE INDEX sync_notes_prior_upload ON sync_notes (prior_upload) WHERE prior_upload IS NOT NULL;
