// POST /api/check { word, image(base64 jpeg) } -> { found, confidence, reason }
// (Игра использует /api/room, этот маршрут оставлен для прямых проверок.)
import { judge } from "./_vision.js";
export const config = { api: { bodyParser: { sizeLimit: "4mb" } } };

export default async function handler(req, res) {
  if (req.method !== "POST") return res.status(405).end();
  const { word, image } = req.body || {};
  if (!word || !image) return res.status(400).json({ error: "bad request" });
  const v = await judge(word, image);
  res.status(v.error ? 502 : 200).json({ found: v.found, confidence: v.confidence, reason: v.reason });
}
