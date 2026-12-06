// ============================================================================
// INICIALIZAÇÃO IDEMPOTENTE DO MONGODB REPLICA SET (rs0) PARA OPLOG CDC
// ============================================================================

try {
  const status = rs.status();
  print("ReplicaSet já ativo: " + status.set);
} catch (err) {
  print("Inicializando ReplicaSet rs0 em mongo:27017...");
  rs.initiate({
    _id: "rs0",
    members: [{ _id: 0, host: "mongo:27017", priority: 1 }]
  });
}

let tentativas = 0;
while (!db.hello().isWritablePrimary && tentativas < 30) {
  print("Aguardando nó assumir PRIMARY...");
  sleep(1000);
  tentativas++;
}

if (!db.hello().isWritablePrimary) {
  throw new Error("Timeout aguardando MongoDB assumir estado PRIMARY no rs0.");
}

const appDb = db.getSiblingDB("ecommerce_events");

const existingCols = appDb.getCollectionNames();
if (!existingCols.includes("clickstream_events")) {
  appDb.createCollection("clickstream_events");
}
if (!existingCols.includes("product_reviews")) {
  appDb.createCollection("product_reviews");
}

appDb.clickstream_events.createIndex({ session_id: 1, criado_em: -1 });
appDb.clickstream_events.createIndex({ cliente_id: 1 });
appDb.clickstream_events.createIndex({ event_type: 1 });
appDb.product_reviews.createIndex({ produto_sku: 1, criado_em: -1 });
appDb.product_reviews.createIndex({ cliente_id: 1 });

print("MongoDB ReplicaSet rs0 configurado com sucesso (coleções e índices prontos).");
