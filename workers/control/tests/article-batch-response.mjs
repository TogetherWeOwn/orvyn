export function readArticleCount(response, body) {
  const headerEnd = 4 + body.readUInt32LE();
  const header = JSON.parse(body.subarray(4, headerEnd));
  const batch = response.headers.has("x-raw-articles") ? header.batch : header;
  return batch.articles.filter((article) => article !== null).length;
}
