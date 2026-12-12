const main = async () => {
  const { verifyPacked } = await import("./consumer.mjs");

  await verifyPacked(require, "CommonJS");
};

void main();
