// Checkpoint 1: Verify writable PRIMARY on rs0 for target database.
// Note: Checkpoint 2 (P1-T5) will add $jsonSchema validation, 6 indexes, and foundation collections.

const hello = db.hello();
if (hello.isWritablePrimary !== true) {
  throw new Error("Expected writable PRIMARY before running init-rs.js");
}

const status = rs.status();
if (status.ok !== 1 || status.set !== "rs0") {
  throw new Error("Expected replica set rs0 to be active");
}

print(`[init-rs.js] Verified database '${db.getName()}' on PRIMARY node of replica set '${status.set}'.`);
