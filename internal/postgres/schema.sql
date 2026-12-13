-- One transaction owns all reservations in the local three-node cluster.
CREATE TABLE IF NOT EXISTS cluster_state (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    term text NOT NULL,
    state jsonb NOT NULL
);
