// A drawing of exactly-once delivery: rows count as delivered only when a whole trip arrives.
const strait = document.querySelector<HTMLElement>('#strait')!;
const find = (s: string) => document.querySelector<HTMLElement>(s)!;
const ferry = find('[data-ferry]'), deck = find('[data-deck]'), log = find('[data-log]');
const sink = find('[data-sink]') as HTMLButtonElement;
const quays = { pg: find('[data-quay=pg]'), kafka: find('[data-quay=kafka]') };
const still = matchMedia('(prefers-reduced-motion: reduce)').matches;
const SHOWN = 12;
let next = 1, done = 0, sunk = 0, load: number[] = [], waiting: number[] = [], sinking = false, wake: (() => void) | null = null;

const crate = (id: number) => `<i>${id}</i>`;
function draw() {
  quays.pg.innerHTML = waiting.slice(0, SHOWN).map(crate).join('');
  const from = Math.max(1, done - SHOWN + 1);
  quays.kafka.innerHTML = Array.from({ length: done - from + 1 }, (_, i) => crate(from + i)).join('');
  deck.innerHTML = load.map(crate).join('');
  find('[data-n=pg]').textContent = String(next - 1);
  find('[data-n=kafka]').textContent = String(done);
  find('[data-n=sunk]').textContent = String(sunk);
}
/** Waits, but ends early when the ferry is sunk. */
const pause = (ms: number) => new Promise<void>((ok) => {
  const t = setTimeout(ok, ms);
  wake = () => { clearTimeout(t); ok(); };
});
const place = (x: number, ms: number) => {
  ferry.style.transition = still ? 'none' : `left ${ms}ms cubic-bezier(.45,.05,.55,.95)`;
  ferry.style.left = x ? 'calc(100% - 220px)' : '0px';
};

sink.addEventListener('click', () => {
  if (sinking || !load.length) return;
  sinking = true;
  sink.disabled = true;
  wake?.();
});
setInterval(() => {
  if (document.hidden || waiting.length >= SHOWN) return;
  waiting.push(next++);
  draw();
}, 900);

async function trips() {
  for (let i = 0; i < 6; i++) waiting.push(next++);
  draw();
  for (;;) {
    ferry.classList.remove('down');
    place(0, 0);
    await pause(700);
    // Rows leave the quay only when Kafka has them; until then Postgres keeps them in its log.
    load = waiting.slice(0, 4);
    log.textContent = `Rows ${load[0]} to ${load.at(-1)} are on the way. Postgres still keeps them.`;
    draw();
    await pause(500);
    if (!sinking) {
      place(100, 4200);
      await pause(still ? 2500 : 4300);
    }
    if (sinking) {
      ferry.style.left = getComputedStyle(ferry).left;
      ferry.style.transition = '';
      ferry.classList.add('down');
      sunk++;
      log.textContent = `Sunk. Kafka threw away the unfinished trip. Rows ${load[0]} to ${load.at(-1)} board again.`;
      draw();
      await new Promise((ok) => setTimeout(ok, 1900));
      load = [];
      sinking = false;
      draw();
      ferry.style.visibility = 'hidden';
      place(0, 0);
      ferry.classList.remove('down');
      void ferry.offsetWidth;
      ferry.style.visibility = '';
      sink.disabled = false;
      continue;
    }
    done = load.at(-1)!;
    waiting = waiting.filter((id) => id > done);
    log.textContent = `Rows up to ${done} are committed in Kafka. Now Postgres may forget them.`;
    load = [];
    draw();
    await pause(500);
    place(0, 1500);
    await pause(still ? 300 : 1500);
  }
}
strait.dataset.ready = '';
void trips();
