// Общая проверка фото. Без ANTHROPIC_API_KEY работает демо (случайный ответ).
const FAILS = ["Это больше похоже на тапок, чем на «W»", "ИИ долго смотрел и увидел только пол. Где «W»?", "Красиво, но это точно не «W»", "Хм, это скорее загадка, чем «W»"];

export async function judge(word, image) {
  const key = process.env.ANTHROPIC_API_KEY;
  if (!key) {
    const f = Math.random() < 0.6;
    return { found: f, confidence: 0.5, reason: f ? `(демо) Засчитано: «${word}»!` : "(демо) " + FAILS[Math.floor(Math.random() * FAILS.length)].replace("W", word) };
  }
  try {
    const r = await fetch("https://api.anthropic.com/v1/messages", {
      method: "POST",
      headers: { "x-api-key": key, "anthropic-version": "2023-06-01", "content-type": "application/json" },
      body: JSON.stringify({
        model: process.env.VISION_MODEL || "claude-haiku-4-5",
        max_tokens: 200,
        system:
          'Ты судья игры. Задание — это предмет («кружка») или условие («что-то синее»). Определи, выполнено ли оно реальным предметом на фото. При промахе в reason добавь мягкий юмор. Фото экрана другого устройства или картинка из интернета = не найдено. Ответь ТОЛЬКО JSON без markdown: {"found":boolean,"confidence":number от 0 до 1,"reason":"одно короткое дружелюбное предложение по-русски"}',
        messages: [{ role: "user", content: [
          { type: "image", source: { type: "base64", media_type: "image/jpeg", data: image } },
          { type: "text", text: `Задание: «${String(word).slice(0, 60)}». Выполнено ли оно на фото?` },
        ] }],
      }),
    });
    const d = await r.json();
    const txt = (d.content || []).map((c) => c.text || "").join("").replace(/```json|```/g, "").trim();
    const j = JSON.parse(txt);
    return { found: !!j.found, confidence: +j.confidence || 0, reason: String(j.reason || "").slice(0, 120) };
  } catch (e) {
    return { found: false, confidence: 0, reason: "ИИ сейчас недоступен, попробуйте ещё раз", error: true };
  }
}
