-- Where the requester asked from, so the closing report can be routed back there.
-- A channel-neutral address: the channel's name plus that channel's id for the user.
-- NULL for tasks created before this migration (the reply is then routed through the
-- org directory).

ALTER TABLE tasks ADD COLUMN reply_channel TEXT;
ALTER TABLE tasks ADD COLUMN reply_user_id TEXT;
