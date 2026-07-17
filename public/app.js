const elements = {
  form: document.querySelector("#upload-form"),
  fileInput: document.querySelector("#file-input"),
  dropZone: document.querySelector("#drop-zone"),
  dropTitle: document.querySelector("#drop-title"),
  dropSubtitle: document.querySelector("#drop-subtitle"),
  fileReadout: document.querySelector("#file-readout"),
  fileName: document.querySelector("#file-name"),
  fileSize: document.querySelector("#file-size"),
  sinkInput: document.querySelector("#sink-input"),
  rateInput: document.querySelector("#rate-input"),
  uploadButton: document.querySelector("#upload-button"),
  cancelButton: document.querySelector("#cancel-button"),
  transfer: document.querySelector("#transfer"),
  transferStatus: document.querySelector("#transfer-status"),
  transferPercent: document.querySelector("#transfer-percent"),
  progressBar: document.querySelector("#progress-bar"),
  uploadId: document.querySelector("#upload-id"),
  transferBytes: document.querySelector("#transfer-bytes"),
  uploadRows: document.querySelector("#upload-rows"),
  metricActive: document.querySelector("#metric-active"),
  metricBytes: document.querySelector("#metric-bytes"),
  metricMemory: document.querySelector("#metric-memory"),
  metricLag: document.querySelector("#metric-lag"),
  pressureReadable: document.querySelector("#pressure-readable"),
  pressureWritable: document.querySelector("#pressure-writable"),
  pressurePauses: document.querySelector("#pressure-pauses"),
  pressureDrains: document.querySelector("#pressure-drains"),
};

let selectedFile;
let activeUploadId;
let request;

function formatBytes(bytes = 0) {
  if (!Number.isFinite(bytes) || bytes <= 0) return "0 B";
  const units = ["B", "KiB", "MiB", "GiB", "TiB"];
  const unit = Math.min(Math.floor(Math.log(bytes) / Math.log(1024)), units.length - 1);
  const value = bytes / 1024 ** unit;
  return `${value.toFixed(unit === 0 ? 0 : value >= 10 ? 1 : 2)} ${units[unit]}`;
}

function formatRate(bytesPerSecond = 0) {
  return `${formatBytes(bytesPerSecond)}/s`;
}

function setSelectedFile(file) {
  selectedFile = file;
  elements.uploadButton.disabled = !file;
  elements.fileReadout.hidden = !file;

  if (!file) return;
  elements.fileName.textContent = file.name;
  elements.fileSize.textContent = formatBytes(file.size);
  elements.dropTitle.textContent = "Payload ready";
  elements.dropSubtitle.textContent = "choose another file to replace it";
}

elements.fileInput.addEventListener("change", () => {
  setSelectedFile(elements.fileInput.files?.[0]);
});

for (const eventName of ["dragenter", "dragover"]) {
  elements.dropZone.addEventListener(eventName, (event) => {
    event.preventDefault();
    elements.dropZone.classList.add("dragging");
  });
}

for (const eventName of ["dragleave", "drop"]) {
  elements.dropZone.addEventListener(eventName, (event) => {
    event.preventDefault();
    elements.dropZone.classList.remove("dragging");
  });
}

elements.dropZone.addEventListener("drop", (event) => {
  setSelectedFile(event.dataTransfer?.files?.[0]);
});

function setTransferProgress(loaded, total) {
  const percent = total > 0 ? Math.min(100, (loaded / total) * 100) : 0;
  elements.transferPercent.textContent = `${percent.toFixed(1)}%`;
  elements.progressBar.style.width = `${percent}%`;
  elements.transferBytes.textContent = `${formatBytes(loaded)} / ${formatBytes(total)}`;
}

function finishTransfer(status, isError = false) {
  elements.transferStatus.textContent = status.toUpperCase();
  elements.transferStatus.style.color = isError ? "var(--danger)" : "var(--signal)";
  elements.cancelButton.hidden = true;
  elements.uploadButton.disabled = !selectedFile;
  activeUploadId = undefined;
  request = undefined;
  void refreshDashboard();
}

elements.form.addEventListener("submit", (event) => {
  event.preventDefault();
  if (!selectedFile || activeUploadId) return;

  activeUploadId = crypto.randomUUID();
  const query = new URLSearchParams({ sink: elements.sinkInput.value });
  const rateKiB = Number(elements.rateInput.value);
  if (Number.isFinite(rateKiB) && rateKiB > 0) {
    query.set("rate", String(rateKiB * 1024));
  }

  elements.transfer.hidden = false;
  elements.cancelButton.hidden = false;
  elements.uploadButton.disabled = true;
  elements.transferStatus.textContent = "STREAMING";
  elements.transferStatus.style.color = "var(--cyan)";
  elements.uploadId.textContent = activeUploadId;
  setTransferProgress(0, selectedFile.size);

  request = new XMLHttpRequest();
  request.open("POST", `/upload?${query}`);
  request.setRequestHeader("X-Upload-Id", activeUploadId);
  request.setRequestHeader("X-File-Name", selectedFile.name);
  request.setRequestHeader("Content-Type", selectedFile.type || "application/octet-stream");

  request.upload.addEventListener("progress", (progress) => {
    setTransferProgress(progress.loaded, progress.total || selectedFile.size);
  });

  request.addEventListener("load", () => {
    let result;
    try { result = JSON.parse(request.responseText); } catch { result = {}; }
    if (request.status >= 200 && request.status < 300) {
      setTransferProgress(selectedFile.size, selectedFile.size);
      finishTransfer("pipeline complete");
    } else {
      finishTransfer(result.error || result.status || `HTTP ${request.status}`, true);
    }
  });
  request.addEventListener("error", () => finishTransfer("network error", true));
  request.addEventListener("abort", () => finishTransfer("client cancelled", true));
  request.send(selectedFile);
});

elements.cancelButton.addEventListener("click", async () => {
  if (!activeUploadId) return;
  elements.transferStatus.textContent = "CANCELLING";
  await fetch(`/uploads/${encodeURIComponent(activeUploadId)}`, { method: "DELETE" });
  request?.abort();
});

function textCell(text, className) {
  const cell = document.createElement("td");
  const span = document.createElement("span");
  span.textContent = text;
  if (className) span.className = className;
  cell.append(span);
  return cell;
}

function renderUploads(uploads) {
  elements.uploadRows.replaceChildren();

  if (uploads.length === 0) {
    const row = document.createElement("tr");
    row.className = "empty-row";
    const cell = document.createElement("td");
    cell.colSpan = 6;
    cell.textContent = "No streams recorded yet.";
    row.append(cell);
    elements.uploadRows.append(row);
    return;
  }

  for (const upload of uploads.slice(0, 12)) {
    const row = document.createElement("tr");
    const payloadCell = document.createElement("td");
    const payloadName = document.createElement("span");
    payloadName.className = "payload-name";
    payloadName.textContent = upload.fileName;
    const payloadMeta = document.createElement("small");
    payloadMeta.className = "payload-meta";
    payloadMeta.textContent = `${upload.storage.toUpperCase()} · ${formatBytes(upload.expectedBytes || upload.bytesReceived)}`;
    payloadCell.append(payloadName, payloadMeta);

    const statusCell = textCell(upload.status.toUpperCase(), `status-pill status-${upload.status}`);

    const progressCell = document.createElement("td");
    const expected = upload.expectedBytes || upload.bytesReceived;
    const percent = expected > 0 ? Math.min(100, upload.bytesReceived / expected * 100) : 0;
    progressCell.append(document.createTextNode(`${percent.toFixed(1)}%`));
    const progressTrack = document.createElement("span");
    progressTrack.className = "mini-progress";
    const progressFill = document.createElement("i");
    progressFill.style.width = `${percent}%`;
    progressTrack.append(progressFill);
    progressCell.append(progressTrack);

    const rateCell = textCell(formatRate(upload.throughputBytesPerSecond));
    const pressureCell = textCell(`${formatBytes(upload.writableLength)} / ${formatBytes(upload.writableHighWaterMark)}`);
    const checksumCell = textCell(upload.checksumSha256 ? upload.checksumSha256.slice(0, 12) : "—", "checksum");
    checksumCell.title = upload.checksumSha256 || upload.error || "Not available";

    row.append(payloadCell, statusCell, progressCell, rateCell, pressureCell, checksumCell);
    elements.uploadRows.append(row);
  }
}

function renderPressure(upload) {
  elements.pressureReadable.textContent = upload
    ? `${formatBytes(upload.readableLength)} / ${formatBytes(upload.readableHighWaterMark)}`
    : "0 / 0 B";
  elements.pressureWritable.textContent = upload
    ? `${formatBytes(upload.writableLength)} / ${formatBytes(upload.writableHighWaterMark)}`
    : "0 / 0 B";
  elements.pressurePauses.textContent = upload ? `${upload.pauseEvents} / ${upload.resumeEvents}` : "0 / 0";
  elements.pressureDrains.textContent = upload ? String(upload.drainEvents) : "0";
}

async function refreshDashboard() {
  try {
    const [metricsResponse, uploadsResponse] = await Promise.all([
      fetch("/metrics"),
      fetch("/uploads"),
    ]);
    if (!metricsResponse.ok || !uploadsResponse.ok) throw new Error("Gateway unavailable");

    const [metrics, uploads] = await Promise.all([
      metricsResponse.json(),
      uploadsResponse.json(),
    ]);

    elements.metricActive.textContent = String(metrics.uploads.active);
    elements.metricBytes.textContent = formatBytes(metrics.uploads.bytesReceived);
    elements.metricMemory.textContent = formatBytes(metrics.memory.rssBytes);
    elements.metricLag.textContent = `${metrics.eventLoopLagMs.toFixed(2)} ms`;
    renderUploads(uploads);
    renderPressure(
      uploads.find((upload) => upload.status === "receiving")
      || uploads.find((upload) => upload.id === activeUploadId)
      || uploads[0],
    );
  } catch {
    elements.metricLag.textContent = "OFFLINE";
  }
}

void refreshDashboard();
setInterval(() => void refreshDashboard(), 1000);
