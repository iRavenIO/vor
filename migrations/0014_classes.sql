-- next_class is the class that a sender was moved to, and next_from the time in microseconds from which it counts. They are
-- empty for a sender that was never moved.
ALTER TABLE vor_sender ADD COLUMN next_class TEXT NOT NULL DEFAULT '';
ALTER TABLE vor_sender ADD COLUMN next_from INTEGER NOT NULL DEFAULT 0;
