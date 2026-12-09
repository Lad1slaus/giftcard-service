const view = Object.fromEntries(
  [...document.querySelectorAll("[id]")].map(element => [element.id, element])
);
const amounts = new Intl.NumberFormat("ru-RU");
const dates = new Intl.DateTimeFormat("ru-RU", { dateStyle: "medium", timeStyle: "short" });
const pageSize = 20;
let cardId;
let offset = 0;
let pendingRedemption;
let busy = false;

async function request(path, { amount, key } = {}) {
  const headers = { Accept: "application/json, application/problem+json" };
  if (amount !== undefined) headers["Content-Type"] = "application/json";
  if (key) headers["Idempotency-Key"] = key;
  let response;
  try {
    response = await fetch(path, amount === undefined
      ? { headers }
      : { method: "POST", headers, body: JSON.stringify({ amount }) });
  } catch {
    throw new Error("Связь с API прервалась. Попробуйте повторить действие.");
  }
  return { status: response.status, data: await response.json() };
}

function accepted(result, expected) {
  if (result.status === expected) return result.data;
  const messages = {
    INSUFFICIENT_BALANCE: "На карте недостаточно средств.",
    IDEMPOTENCY_KEY_REUSED: "Этот ключ уже использован для другой суммы."
  };
  throw new Error(messages[result.data.code] ?? `API вернул HTTP ${result.status}.`);
}

function showStatus(message, error = false) {
  view.status.dataset.error = error;
  view.status.textContent = message;
}

function syncControls() {
  for (const control of document.querySelectorAll("input, button")) control.disabled = busy;
  for (const control of [...view["redeem-form"].elements, view.refresh, view.more]) {
    control.disabled = busy || !cardId;
  }
}

async function run(action) {
  if (busy) return;
  busy = true;
  syncControls();
  showStatus("Запрос выполняется…");
  try {
    showStatus(await action());
  } catch (error) {
    showStatus(error.message, true);
  } finally {
    busy = false;
    syncControls();
  }
}

function operationRow(operation) {
  const row = document.createElement("li");
  const details = document.createElement("details");
  const label = document.createElement("summary");
  const id = document.createElement("code");
  const amount = document.createElement("strong");
  const time = document.createElement("time");
  const remaining = document.createElement("small");
  const issued = operation.type === "ISSUED";
  label.textContent = issued ? "Выпуск карты" : "Списание";
  id.textContent = operation.id;
  amount.textContent = `${issued ? "+" : "−"}${amounts.format(operation.amount)}`;
  time.dateTime = operation.occurredAt;
  time.textContent = dates.format(new Date(operation.occurredAt));
  remaining.textContent = `Остаток ${amounts.format(operation.balanceAfter)}`;
  details.append(label, id);
  row.append(details, amount, time, remaining);
  return row;
}

async function loadHistory(start = 0) {
  const operations = accepted(await request(
    `/cards/${cardId}/operations?limit=${pageSize}&offset=${start}`
  ), 200);
  if (start === 0) view.history.replaceChildren();
  const rows = operations.map(operationRow);
  view.history.append(...rows);
  view["empty-history"].hidden = view.history.childElementCount > 0;
  offset = start + rows.length;
  view.more.hidden = rows.length < pageSize;
}

async function reportTransaction(message) {
  try {
    await refreshCard();
    return message;
  } catch {
    return `${message} Данные карты пока не обновились. Нажмите «Обновить».`;
  }
}

function showBalance(value) {
  view.balance.textContent = amounts.format(value);
}

async function refreshCard() {
  const card = accepted(await request(`/cards/${cardId}`), 200);
  showBalance(card.balance);
  await loadHistory();
  return card.balance;
}

async function issueCard(amount) {
  const card = accepted(await request("/cards", { amount }), 201);
  cardId = card.id;
  pendingRedemption = undefined;
  offset = 0;
  view.history.replaceChildren();
  view["empty-history"].hidden = false;
  view.more.hidden = true;
  view["card-id"].textContent = card.id;
  showBalance(card.balance);
}

function redeem(amount, key) {
  return request(`/cards/${cardId}/redemptions`, { amount, key });
}

function redeemKey() {
  return crypto.randomUUID();
}

view["issue-form"].addEventListener("submit", event => {
  event.preventDefault();
  const amount = view["issue-amount"].valueAsNumber;
  run(async () => {
    await issueCard(amount);
    return reportTransaction(`Карта выпущена. Начальный баланс ${amounts.format(amount)}.`);
  });
});

view["redeem-form"].addEventListener("submit", event => {
  event.preventDefault();
  const amount = view["redeem-amount"].valueAsNumber;
  run(async () => {
    if (pendingRedemption?.amount !== amount) pendingRedemption = { amount, key: redeemKey() };
    const result = await redeem(amount, pendingRedemption.key);
    pendingRedemption = undefined;
    const operation = accepted(result, 200);
    showBalance(operation.balanceAfter);
    return reportTransaction(
      `Списано ${amounts.format(amount)}. Остаток после операции ${amounts.format(operation.balanceAfter)}.`
    );
  });
});

view.refresh.addEventListener("click", () => run(async () => {
  await refreshCard();
  return "Баланс и журнал обновлены.";
}));

view.more.addEventListener("click", () => run(async () => {
  await loadHistory(offset);
  return "Журнал загружен.";
}));

view.concurrent.addEventListener("click", () => run(async () => {
  await issueCard(100);
  const [first, second] = await Promise.all([redeem(80, redeemKey()), redeem(80, redeemKey())]);
  const balance = await refreshCard();
  const failed = [first, second].find(result => result.data.code === "INSUFFICIENT_BALANCE");
  if (![first, second].some(result => result.status === 200) || failed?.status !== 409 || balance !== 20) {
    throw new Error(`Неожиданный результат. HTTP ${first.status} и HTTP ${second.status}, остаток ${balance}.`);
  }
  return `HTTP ${first.status} и HTTP ${second.status}. Прошло одно списание, остаток 20.`;
}));

view.replay.addEventListener("click", () => run(async () => {
  await issueCard(100);
  const key = redeemKey();
  const original = accepted(await redeem(30, key), 200);
  const repeated = accepted(await redeem(30, key), 200);
  const balance = await refreshCard();
  if (original.id !== repeated.id || balance !== 70 || view.history.childElementCount !== 2) {
    throw new Error("Повтор вернул другую операцию, баланс или историю.");
  }
  return "Оба ответа HTTP 200 содержат один ID операции. Остаток 70, в журнале одно списание.";
}));
