// The animated ship map. Plain JavaScript and two canvases, no libraries.
//
// app.py sends the data once (see pack_track in data.py). After that everything runs in the browser:
//   1. Data       unpack the positions of every ship
//   2. Camera     turn longitude and latitude into pixels, zoom, pan, fly
//   3. Ships      work out where each ship is at the current moment, and draw it
//   4. Timeline   the queue chart under the map, which is also the time slider
//   5. Controls   buttons, mouse and keyboard
//   6. Streamlit  receive the data from Python

const COLORS = { moving: "#338ced", anchored: "#d28e05", drifting: "#e24d8b", docked: "#aab8c8" };
const KINDS = ["moving", "anchored", "docked", "drifting", "elsewhere"]; // same order as ACTIVITIES in data.py
const PORT = [-118.21, 33.735];
const HOUR = 60; // all times are in minutes since the start of the data

const $ = (id) => document.getElementById(id);
const canvas = $("map"), screen2d = canvas.getContext("2d");
let ctx = screen2d; // where the map functions draw: the screen, or a saved picture (see drawSaved)
const chart = $("timeline"), chartScreen = chart.getContext("2d");
const calm = matchMedia("(prefers-reduced-motion: reduce)").matches;

let data = null, coast = null;
let now = 0, playing = false, speed = 8; // speed: hours of 2021 per real second
let hovered = null, pinned = null, mouse = null, chapter = null;
let dirty = true; // true when something changed and the map must be drawn again

// ------------------------------------------------------------------ 1. Data

// The positions arrive as one block of bytes: all times, then all longitudes, and so on.
// Longitude and latitude are whole numbers from 0 to 65535 across the box, about 10 meters per step.
function unpack(args) {
  const n = args.count, bytes = args.track, box = args.box;
  const buffer = bytes.buffer.slice(bytes.byteOffset, bytes.byteOffset + bytes.byteLength);
  const time = new Uint32Array(buffer, 0, n);
  const x = new Uint16Array(buffer, 4 * n, n);
  const y = new Uint16Array(buffer, 6 * n, n);
  const heading = new Uint8Array(buffer, 8 * n, n); // in steps of 2 degrees, 255 = not known
  const kind = new Uint8Array(buffer, 9 * n, n);
  return {
    ...args, time, heading, kind,
    lon: (i) => box[0] + (x[i] / 65535) * (box[2] - box[0]),
    lat: (i) => box[1] + (y[i] / 65535) * (box[3] - box[1]),
    end: (args.queue.anchored.length - 1) * HOUR,
  };
}

const clockTime = (minutes) => new Date(data.start * 1000 + minutes * 60000);
const format = (minutes, options) => clockTime(minutes).toLocaleString("en-US", { timeZone: "UTC", ...options });

// ------------------------------------------------------------------ 2. Camera

// A flat map: one degree of longitude is drawn shorter than one of latitude, as it is at 33.7° north.
const SQUEEZE = Math.cos((33.7 * Math.PI) / 180);
const VIEWS = { // center and height in degrees of latitude
  port: { lon: -118.236, lat: 33.744, span: 0.07 },
  bay: { lon: -118.33, lat: 33.61, span: 0.62 },
  coast: { lon: -120.1, lat: 33.2, span: 4.3 },
};
const camera = { ...VIEWS.bay };
let flight = null;

const width = () => canvas.clientWidth, height = () => canvas.clientHeight;
const scale = () => height() / camera.span; // pixels per degree of latitude
const toX = (lon) => width() / 2 + (lon - camera.lon) * SQUEEZE * scale();
const toY = (lat) => height() / 2 - (lat - camera.lat) * scale();
const toLon = (x) => camera.lon + (x - width() / 2) / (SQUEEZE * scale());
const toLat = (y) => camera.lat - (y - height() / 2) / scale();

function flyTo(name) {
  document.querySelectorAll("[data-view]").forEach((b) => b.classList.toggle("on", b.dataset.view === name));
  flight = { from: { ...camera }, to: VIEWS[name], start: performance.now(), length: calm ? 1 : 1400 };
}

function moveCamera(clock) {
  if (!flight) return;
  const part = Math.min(1, (clock - flight.start) / flight.length);
  const ease = part * part * (3 - 2 * part); // slow start, slow end
  // Zoom by equal factors, not equal steps, and let the center follow the zoom.
  const { from, to } = flight, ratio = to.span / from.span;
  camera.span = from.span * ratio ** ease;
  const moved = Math.abs(ratio - 1) < 0.01 ? ease : (camera.span - from.span) / (to.span - from.span);
  camera.lon = from.lon + (to.lon - from.lon) * moved;
  camera.lat = from.lat + (to.lat - from.lat) * moved;
  if (part === 1) flight = null;
  dirty = true;
}

function zoom(factor, x, y) {
  const lon = toLon(x), lat = toLat(y);
  camera.span = Math.min(5.5, Math.max(0.02, camera.span * factor));
  camera.lon += lon - toLon(x); // keep the point under the mouse in place
  camera.lat += lat - toLat(y);
  flight = null;
  dirty = true;
}

// ------------------------------------------------------------------ Background: sea, land, labels

function tracePolygons(polygons) {
  ctx.beginPath();
  for (const rings of polygons)
    for (const ring of rings) {
      ring.forEach(([lon, lat], i) => (i ? ctx.lineTo(toX(lon), toY(lat)) : ctx.moveTo(toX(lon), toY(lat))));
      ctx.closePath();
    }
}

function traceLines(lines) {
  ctx.beginPath();
  for (const line of lines)
    line.forEach(([lon, lat], i) => (i ? ctx.lineTo(toX(lon), toY(lat)) : ctx.moveTo(toX(lon), toY(lat))));
}

function drawLand(polygons, outline) {
  tracePolygons(polygons);
  ctx.fillStyle = "#101d2d";
  ctx.fill("evenodd");
  // The outline is a separate set of lines, so that the edges of the data are not drawn as coast.
  traceLines(outline);
  ctx.strokeStyle = "rgba(70, 130, 180, .16)";
  ctx.lineWidth = camera.span < 1 ? 6 : 3;
  ctx.stroke();
  ctx.strokeStyle = "#3b6388";
  ctx.lineWidth = 1;
  ctx.stroke();
}

// The coast and the queue chart have thousands of points but rarely change. Draw them once on a hidden
// canvas, and copy that picture to the screen until something in `key` is different.
const saved = {};
function drawSaved(name, key, element, target, draw) {
  const old = saved[name], ratio = element.width / element.clientWidth;
  key = `${key} ${element.width} ${element.height}`;
  if (!old || old.key !== key) {
    const picture = document.createElement("canvas");
    picture.width = element.width;
    picture.height = element.height;
    const context = picture.getContext("2d");
    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    draw(context);
    saved[name] = { key, picture };
  }
  target.drawImage(saved[name].picture, 0, 0, element.clientWidth, element.clientHeight);
}

function drawBackground() {
  const w = width(), h = height();
  const sea = ctx.createRadialGradient(toX(PORT[0]), toY(PORT[1]), 0, toX(PORT[0]), toY(PORT[1]), Math.max(w, h));
  sea.addColorStop(0, "#0a1a2e");
  sea.addColorStop(1, "#050b14");
  ctx.fillStyle = sea;
  ctx.fillRect(0, 0, w, h);

  // Rings around the port show distance in nautical miles (60 to a degree of latitude).
  ctx.font = "11px system-ui, sans-serif";
  ctx.textAlign = "center";
  for (const miles of [5, 10, 25, 50, 100, 150, 200]) {
    const radius = (miles / 60) * scale();
    if (radius < 90 || radius > 1.6 * w) continue;
    ctx.beginPath();
    ctx.arc(toX(PORT[0]), toY(PORT[1]), radius, 0, 7);
    ctx.strokeStyle = "rgba(110, 150, 190, .17)";
    ctx.lineWidth = 1;
    ctx.stroke();
    ctx.fillStyle = "#6f8399";
    const angle = (130 * Math.PI) / 180; // label toward the southwest, over open water
    ctx.fillText(`${miles} nm`, toX(PORT[0]) + radius * Math.cos(angle), toY(PORT[1]) + radius * Math.sin(angle));
  }

  if (now >= data.rule && camera.span > 1) drawRuleArea();

  // The coast comes in two versions: rough for everywhere, detailed for the harbor.
  const [west, south, east, north] = coast.near_box;
  ctx.save();
  ctx.beginPath();
  ctx.rect(0, 0, w, h);
  ctx.rect(toX(west), toY(north), toX(east) - toX(west), toY(south) - toY(north));
  ctx.clip("evenodd"); // everywhere except the harbor box
  drawLand(coast.far, coast.far_outline);
  ctx.restore();
  ctx.save();
  ctx.beginPath();
  ctx.rect(toX(west), toY(north), toX(east) - toX(west), toY(south) - toY(north));
  ctx.clip();
  drawLand(coast.near, coast.near_outline);
  if (camera.span < 1) {
    traceLines(coast.roads);
    ctx.strokeStyle = "rgba(214, 160, 90, .22)";
    ctx.lineWidth = camera.span < 0.2 ? 2 : 1;
    ctx.stroke();
  }
  traceLines(coast.breakwaters);
  ctx.strokeStyle = "#5d86ab";
  ctx.lineWidth = camera.span < 0.2 ? 2.5 : 1.2;
  ctx.stroke();
  ctx.restore();

  if (camera.span < 1.2) drawAnchorage();
  drawLabels();
}

function drawAnchorage() {
  traceLines([data.anchorage]);
  ctx.setLineDash([5, 5]);
  ctx.strokeStyle = "rgba(210, 142, 5, .55)";
  ctx.lineWidth = 1;
  ctx.stroke();
  ctx.setLineDash([]);
}

// The area ships were asked to stay out of from November 16, about 150 miles west and 50 north and south.
function drawRuleArea() {
  const west = PORT[0] - 150 / 60 / SQUEEZE, north = PORT[1] + 50 / 60, south = PORT[1] - 50 / 60;
  ctx.setLineDash([8, 6]);
  ctx.strokeStyle = "rgba(230, 237, 245, .5)";
  ctx.lineWidth = 1.2;
  ctx.strokeRect(toX(west), toY(north), toX(-117) - toX(west), toY(south) - toY(north));
  ctx.setLineDash([]);
  ctx.fillStyle = "#b9c7d6";
  ctx.textAlign = "left";
  ctx.fillText("From Nov 16: ships asked to wait outside this area (approximate)", toX(west) + 8, toY(south) + 16);
}

const LABELS = [ // text, longitude, latitude, show when the view height is between these two values
  ["Los Angeles", -118.25, 34.05, 0.7, 9], ["San Diego", -117.12, 32.75, 1.5, 9],
  ["Santa Barbara", -119.7, 34.5, 1.5, 9], ["Catalina Island", -118.42, 33.37, 0.4, 9],
  ["PACIFIC OCEAN", -122.6, 32.3, 2, 9], ["Long Beach", -118.17, 33.8, 0.12, 1.2],
  ["Anchorage", -118.06, 33.652, 0.15, 1.2], ["Port of Los Angeles", -118.253, 33.7295, 0, 0.12],
  ["Port of Long Beach", -118.2165, 33.7475, 0, 0.12], ["Breakwater", -118.225, 33.7165, 0, 0.2],
];

function drawLabels() {
  ctx.textAlign = "center";
  ctx.font = "12px system-ui, sans-serif";
  ctx.fillStyle = "#8fa1b5";
  for (const [text, lon, lat, from, to] of LABELS)
    if (camera.span >= from && camera.span < to) ctx.fillText(text, toX(lon), toY(lat));
}

// ------------------------------------------------------------------ 3. Ships

const LONGEST_SILENCE = { moving: 90, stopped: 36 * HOUR }; // minutes, before a ship is hidden
const TRAIL = 8 * HOUR;

// The last position of a ship at or before a moment (binary search), or -1.
function indexAt(ship, moment) {
  let low = ship.from, high = ship.to;
  while (low < high) {
    const middle = (low + high) >> 1;
    if (data.time[middle] <= moment) low = middle + 1;
    else high = middle;
  }
  return low - 1 >= ship.from ? low - 1 : -1;
}

// Where a ship is right now: between its last position and its next one.
function locate(ship, moment) {
  const i = indexAt(ship, moment);
  if (i < 0) return null;
  const kind = KINDS[data.kind[i]], limit = kind === "moving" ? LONGEST_SILENCE.moving : LONGEST_SILENCE.stopped;
  const gap = i + 1 < ship.to ? data.time[i + 1] - data.time[i] : Infinity;
  const spot = { ship, i, kind, lon: data.lon(i), lat: data.lat(i), heading: data.heading[i] };
  if (gap > limit) {
    // The ship went silent. Leave it on the map for as long as one normal step, then hide it.
    return moment - data.time[i] <= (kind === "moving" ? 30 : 6 * HOUR) ? spot : null;
  }
  const part = (moment - data.time[i]) / gap;
  spot.lon += (data.lon(i + 1) - spot.lon) * part;
  spot.lat += (data.lat(i + 1) - spot.lat) * part;
  return spot;
}

function drawTrail(spot, color, minutes) {
  let x = toX(spot.lon), y = toY(spot.lat), later = now;
  ctx.strokeStyle = color;
  for (let i = spot.i; i >= spot.ship.from && data.time[i] > now - minutes; i--) {
    if (later - data.time[i] > LONGEST_SILENCE.moving && KINDS[data.kind[i]] === "moving") break;
    const px = toX(data.lon(i)), py = toY(data.lat(i));
    ctx.globalAlpha = 0.55 * (1 - (now - data.time[i]) / minutes);
    ctx.beginPath();
    ctx.moveTo(x, y);
    ctx.lineTo(px, py);
    ctx.stroke();
    [x, y, later] = [px, py, data.time[i]];
  }
  ctx.globalAlpha = 1;
}

// A soft round glow, painted once per color and then stamped under every ship.
const glows = {};
function glow(color) {
  if (glows[color]) return glows[color];
  const image = document.createElement("canvas");
  image.width = image.height = 64;
  const c = image.getContext("2d"), fade = c.createRadialGradient(32, 32, 0, 32, 32, 32);
  fade.addColorStop(0, color + "88");
  fade.addColorStop(1, color + "00");
  c.fillStyle = fade;
  c.fillRect(0, 0, 64, 64);
  return (glows[color] = image);
}

// Direction the bow points, in radians on screen. Uses the compass, or else the ship's path.
function direction(spot) {
  if (spot.heading !== 255) return ((spot.heading * 2 - 90) * Math.PI) / 180;
  const next = Math.min(spot.i + 1, spot.ship.to - 1);
  return Math.atan2(toY(data.lat(next)) - toY(data.lat(spot.i)), toX(data.lon(next)) - toX(data.lon(spot.i)));
}

function drawShip(spot, size) {
  const x = toX(spot.lon), y = toY(spot.lat);
  spot.x = x;
  spot.y = y;
  if (x < -40 || y < -40 || x > width() + 40 || y > height() + 40) return;
  const kind = spot.kind === "elsewhere" ? "docked" : spot.kind, color = COLORS[kind];

  // Zoomed in far enough, a ship is drawn as a hull in its real length and width.
  const metersToPixels = scale() / 111320;
  const length = (spot.ship.length || 200) * metersToPixels;
  if (length > 9) {
    const beam = Math.max(3, (spot.ship.width || 30) * metersToPixels);
    ctx.save();
    ctx.translate(x, y);
    ctx.rotate(direction(spot));
    ctx.beginPath();
    ctx.moveTo(length / 2, 0);
    ctx.lineTo(length * 0.36, -beam / 2);
    ctx.lineTo(-length / 2, -beam / 2);
    ctx.lineTo(-length / 2, beam / 2);
    ctx.lineTo(length * 0.36, beam / 2);
    ctx.closePath();
    ctx.globalAlpha = 0.9;
    ctx.fillStyle = color;
    ctx.fill();
    ctx.globalAlpha = 1;
    ctx.strokeStyle = "#050b14";
    ctx.lineWidth = 1;
    ctx.stroke();
    ctx.restore();
    return;
  }

  if (kind !== "docked") ctx.drawImage(glow(color), x - size * 3, y - size * 3, size * 6, size * 6);
  ctx.fillStyle = color;
  ctx.beginPath();
  if (kind === "moving") {
    ctx.save();
    ctx.translate(x, y);
    ctx.rotate(direction(spot));
    ctx.moveTo(size * 1.5, 0);
    ctx.lineTo(-size, -size * 0.9);
    ctx.lineTo(-size * 0.4, 0);
    ctx.lineTo(-size, size * 0.9);
    ctx.fill();
    ctx.restore();
  } else if (kind === "docked") {
    ctx.fillRect(x - size * 0.6, y - size * 0.6, size * 1.2, size * 1.2);
  } else if (kind === "drifting") {
    ctx.arc(x, y, size * 0.85, 0, 7);
    ctx.strokeStyle = color;
    ctx.lineWidth = size * 0.55;
    ctx.stroke();
  } else {
    ctx.arc(x, y, size, 0, 7);
    ctx.fill();
  }
}

let spots = [];
function drawMap() {
  const place = [camera.lon, camera.lat, camera.span, now >= data.rule].join();
  drawSaved("coast", place, canvas, screen2d, (context) => {
    ctx = context;
    drawBackground();
    ctx = screen2d;
  });
  spots = data.ships.map((ship) => locate(ship, now)).filter(Boolean);

  const size = camera.span > 2 ? 3 : camera.span > 0.25 ? 4.2 : 5;
  ctx.lineWidth = 1.4;
  for (const spot of spots) if (spot.kind === "moving") drawTrail(spot, COLORS.moving, TRAIL);

  // The ship under the mouse, or the one that was clicked, shows its path of the last month.
  hovered = mouse ? nearest(mouse.x, mouse.y) : null;
  const chosen = spots.find((s) => s.ship === (pinned || (hovered && hovered.ship)));
  if (chosen) {
    ctx.lineWidth = 2;
    drawTrail(chosen, "#e6edf5", 30 * 24 * HOUR);
  }
  for (const kind of ["elsewhere", "docked", "moving", "anchored", "drifting"])
    for (const spot of spots) if (spot.kind === kind) drawShip(spot, size);
  if (chosen) {
    ctx.beginPath();
    ctx.arc(toX(chosen.lon), toY(chosen.lat), 13, 0, 7);
    ctx.strokeStyle = "#e6edf5";
    ctx.lineWidth = 1.5;
    ctx.stroke();
  }
  showTip(chosen);
  showCounts();
}

function nearest(x, y) {
  let best = null, closest = 16;
  for (const spot of spots) {
    const distance = Math.hypot(toX(spot.lon) - x, toY(spot.lat) - y);
    if (distance < closest) [best, closest] = [spot, distance];
  }
  return best;
}

const PHRASES = { moving: "Moving", anchored: "At anchor", drifting: "Drifting at sea", docked: "Docked", elsewhere: "Stopped at another port" };

function showTip(spot) {
  const tip = $("tip");
  tip.hidden = !spot;
  if (!spot) return;
  // How long has it been doing this? Walk back to where the current activity began.
  let first = spot.i;
  while (first > spot.ship.from && data.kind[first - 1] === data.kind[spot.i]) first--;
  const hours = Math.round((now - data.time[first]) / HOUR);
  const time = hours < 48 ? `${hours} hours` : `${Math.round(hours / 24)} days`;
  const { name, category, length } = spot.ship;
  // textContent, not innerHTML: ship names are typed in by crews.
  const title = document.createElement("b"), details = document.createElement("span");
  title.textContent = name || "Unnamed ship";
  details.textContent = [category === "tanker" ? "Tanker" : "Cargo ship", length && `${length} m long`].filter(Boolean).join(", ");
  tip.replaceChildren(title, details, document.createElement("br"), `${PHRASES[spot.kind]} for ${time}`);
  const x = toX(spot.lon), y = toY(spot.lat);
  tip.style.left = `${Math.max(8, Math.min(x + 18, width() - tip.offsetWidth - 8))}px`;
  tip.style.top = `${Math.max(8, Math.min(y + 14, height() - tip.offsetHeight - 8))}px`;
}

function showCounts() {
  const q = data.queue, hour = Math.min(Math.floor(now / HOUR), q.anchored.length - 1);
  $("date").textContent = format(now, { month: "short", day: "numeric", year: "numeric" });
  $("hour").textContent = format(now, { hour: "2-digit", minute: "2-digit", hour12: false }) + " UTC";
  $("queueCount").textContent = q.anchored[hour] + q.drifting[hour];
  $("nAnchored").textContent = q.anchored[hour];
  $("nDrifting").textContent = q.drifting[hour];
  $("nDocked").textContent = q.docked[hour];
  $("nMoving").textContent = spots.filter((s) => s.kind === "moving").length;
  $("hole").hidden = !data.holes.some(([from, to]) => now >= from && now < to);
}

// ------------------------------------------------------------------ 4. Timeline

const EDGE = { left: 14, right: 14, top: 24, bottom: 20 };
const chartX = (t) => EDGE.left + (t / data.end) * (chart.clientWidth - EDGE.left - EDGE.right);
const chartY = (ships) => chart.clientHeight - EDGE.bottom - (ships / 125) * (chart.clientHeight - EDGE.top - EDGE.bottom);

function drawQueue(c) {
  const q = data.queue;
  const band = (low, high, color) => {
    c.beginPath();
    for (let i = 0; i < high.length; i++) c.lineTo(chartX(i * HOUR), chartY(low[i] + high[i]));
    for (let i = high.length - 1; i >= 0; i--) c.lineTo(chartX(i * HOUR), chartY(low[i]));
    c.closePath();
    c.fillStyle = color;
    c.fill();
  };
  band(q.anchored.map(() => 0), q.anchored, COLORS.anchored);
  band(q.anchored, q.drifting, COLORS.drifting);
}

function drawTimeline() {
  const c = chartScreen, w = chart.clientWidth, h = chart.clientHeight, base = chartY(0);
  c.clearRect(0, 0, w, h);
  drawSaved("queue", "", chart, c, drawQueue);

  // Darken what has not been played yet.
  c.fillStyle = "rgba(10, 20, 34, .62)";
  c.fillRect(chartX(now), EDGE.top - 6, w, base - EDGE.top + 6);

  c.font = "11px system-ui, sans-serif";
  c.fillStyle = "#8fa1b5";
  c.textAlign = "left";
  for (let t = new Date(data.start * 1000), first = true; ; first = false) {
    if (!first) t = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth() + 1, 1));
    const x = chartX(t.getTime() / 60000 - data.start / 60);
    if (x > w - EDGE.right) break;
    c.fillRect(x, base, 1, 5);
    c.fillText(t.toLocaleString("en-US", { month: "short", timeZone: "UTC" }), x + 4, h - 6);
  }
  c.fillText("Ships waiting: at anchor (gold) + drifting (pink)", EDGE.left, 13);

  const rule = chartX(data.rule);
  c.fillStyle = "#e6edf5";
  c.fillRect(rule, EDGE.top - 8, 1, base - EDGE.top + 8);
  c.fillText("Nov 16: new waiting rule", rule + 5, 13);

  const x = chartX(now);
  c.fillRect(x - 1, EDGE.top - 6, 2, base - EDGE.top + 6);
  c.beginPath();
  c.arc(x, base, 6, 0, 7);
  c.fill();
  chart.setAttribute("aria-valuetext", format(now, { month: "long", day: "numeric" }));
}

// ------------------------------------------------------------------ 5. Controls

function goTo(minutes) {
  now = Math.max(0, Math.min(data.end, minutes));
  dirty = true;
}

function setPlaying(value) {
  playing = value;
  if (playing && now >= data.end) now = 0;
  $("play").textContent = playing ? "❚❚" : "▶";
}

function setChapter(chosen) {
  chapter = chosen;
  document.querySelectorAll("#chapters button").forEach((b, i) => b.classList.toggle("on", data.chapters[i] === chosen));
  $("caption").hidden = !chosen;
  if (chosen) $("caption").textContent = chosen.text;
}

function connectControls() {
  $("play").onclick = () => setPlaying(!playing);
  document.querySelectorAll("#speeds button").forEach((button) => {
    button.onclick = () => {
      speed = Number(button.dataset.speed);
      document.querySelectorAll("#speeds button").forEach((b) => b.classList.toggle("on", b === button));
    };
  });
  document.querySelectorAll("[data-view]").forEach((b) => (b.onclick = () => flyTo(b.dataset.view)));
  document.querySelectorAll("[data-zoom]").forEach((b) => (b.onclick = () => zoom(Number(b.dataset.zoom), width() / 2, height() / 2)));
  for (const item of data.chapters) {
    const button = document.createElement("button");
    button.textContent = item.title;
    button.onclick = () => {
      setPlaying(false);
      goTo(item.time);
      flyTo(item.view);
      setChapter(item);
    };
    $("chapters").append(button);
  }

  // Map: drag to move, click it and use the wheel to zoom, point at a ship to see it, click to keep it selected.
  let grab = null, moved = false, awake = false;
  canvas.onpointerdown = (e) => {
    grab = { x: e.offsetX, y: e.offsetY };
    moved = false;
    awake = true;
    canvas.setPointerCapture(e.pointerId);
  };
  canvas.onpointermove = (e) => {
    mouse = { x: e.offsetX, y: e.offsetY };
    if (grab && Math.hypot(e.offsetX - grab.x, e.offsetY - grab.y) > (moved ? 0 : 3)) {
      moved = true;
      flight = null;
      canvas.classList.add("dragging");
      camera.lon -= (e.offsetX - grab.x) / (SQUEEZE * scale());
      camera.lat += (e.offsetY - grab.y) / scale();
      grab = { x: e.offsetX, y: e.offsetY };
    }
    dirty = true;
  };
  canvas.onpointerup = (e) => {
    if (!moved) {
      const spot = nearest(e.offsetX, e.offsetY);
      pinned = spot ? spot.ship : null;
    }
    grab = null;
    canvas.classList.remove("dragging");
    dirty = true;
  };
  canvas.onpointerleave = () => { mouse = null; awake = false; dirty = true; };
  canvas.addEventListener("wheel", (e) => {
    if (!awake && !e.ctrlKey && !e.metaKey) return; // until the map is clicked, the wheel scrolls the page
    e.preventDefault();
    zoom(Math.exp(e.deltaY * 0.0016), e.offsetX, e.offsetY);
  }, { passive: false });

  // Timeline: drag, or use the arrow keys.
  const seek = (e) => {
    setChapter(null);
    goTo(((e.offsetX - EDGE.left) / (chart.clientWidth - EDGE.left - EDGE.right)) * data.end);
  };
  chart.onpointerdown = (e) => { chart.setPointerCapture(e.pointerId); seek(e); };
  chart.onpointermove = (e) => { if (e.buttons) seek(e); };
  chart.onkeydown = (e) => {
    const step = { ArrowLeft: -6, ArrowRight: 6, PageDown: -24 * 7, PageUp: 24 * 7 }[e.key];
    if (step) { e.preventDefault(); setChapter(null); goTo(now + step * HOUR); }
    if (e.key === " ") { e.preventDefault(); setPlaying(!playing); }
  };
}

// Canvases need as many pixels as the screen really has, or they look blurry.
function fit(element, context) {
  const ratio = window.devicePixelRatio || 1;
  element.width = element.clientWidth * ratio;
  element.height = element.clientHeight * ratio;
  context.setTransform(ratio, 0, 0, ratio, 0, 0);
  dirty = true;
}

// Called by the browser before every screen refresh, usually 60 times a second.
let lastFrame = 0;
function frame(clock) {
  const seconds = Math.min(0.1, (clock - lastFrame) / 1000);
  lastFrame = clock;
  if (playing) {
    goTo(now + seconds * speed * HOUR);
    if (chapter && now > chapter.time + 36 * HOUR) setChapter(null);
    if (now >= data.end) setPlaying(false);
  }
  moveCamera(clock);
  if (dirty) {
    dirty = false;
    drawMap();
    drawTimeline();
  }
  requestAnimationFrame(frame);
}

// ------------------------------------------------------------------ 6. Streamlit

// Streamlit shows this page in a frame and talks to it with messages.
const tellStreamlit = (type, extra) => window.parent.postMessage({ isStreamlitMessage: true, type, ...extra }, "*");
const reportHeight = () => tellStreamlit("streamlit:setFrameHeight", { height: document.body.scrollHeight });

window.addEventListener("message", async (event) => {
  if (event.source !== window.parent || event.data.type !== "streamlit:render" || data) return;
  data = unpack(event.data.args);
  coast = await (await fetch("coast.json")).json();
  connectControls();
  now = data.chapters[0].time;
  setChapter(data.chapters[0]);
  for (const [element, context] of [[canvas, screen2d], [chart, chartScreen]])
    new ResizeObserver(() => { fit(element, context); reportHeight(); }).observe(element);
  requestAnimationFrame(frame);
  if (!calm) setPlaying(true);
});

tellStreamlit("streamlit:componentReady", { apiVersion: 1 });
