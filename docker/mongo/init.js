const id = { bsonType: "string", maxLength: 200, pattern: "\\S" };
const schema = {
    bsonType: "object",
    required: ["_id", "userId", "drawId", "participatedAt", "winning"],
    properties: {
        _id: id,
        userId: id,
        drawId: id,
        participatedAt: { bsonType: "date" },
        winning: { bsonType: "bool" }
    }
};

db.participations.createIndex(
    { userId: 1, participatedAt: -1, _id: -1 },
    { name: "player_history" }
);
db.participations.createIndex(
    { drawId: 1, winning: 1, participatedAt: -1, _id: -1 },
    { name: "draw_winners" }
);

const result = db.runCommand({
    collMod: "participations",
    validator: { $jsonSchema: schema },
    validationLevel: "strict",
    validationAction: "error"
});
if (!result.ok) throw new Error(result.errmsg);
