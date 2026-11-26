(function () {
  const ENDPOINT = "/api/cd2/upload-control";
  const helper = () => window.IsoPacker;

  // Same rule as upload_control.rapid_pause_windows: NAS rapid upload runs
  // every `interval` hours from 00:00; pause our uploads for `gap` hours after.
  function rapidWindows(interval, gap) {
    interval = Number(interval); gap = Number(gap);
    if (!Number.isInteger(interval) || interval < 1 || interval > 24) throw new Error("网盘秒传间隔请填 1 到 24 的整数小时。");
    if (!Number.isInteger(gap) || gap < 1 || gap >= interval) throw new Error("安全间隔请至少填 1 小时，且小于网盘秒传间隔。");
    const pad = (hour) => `${String(hour % 24).padStart(2, "0")}:00`;
    const windows = [];
    for (let hour = 0; hour < 24; hour += interval) windows.push({ start: pad(hour), end: pad(hour + gap) });
    return windows;
  }

  function windowsText(windows) {
    return windows.map((item) => `${item.start}–${item.end}${item.end < item.start ? "（次日）" : ""}`).join("、");
  }

  function beijingInputValue(timestamp) {
    return new Date(timestamp + 8 * 3600000).toISOString().slice(0, 16);
  }

  function pauseUntilIso(value, now = Date.now()) {
    if (!/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(value || "")) throw new Error("请选择暂停结束的北京时间。");
    const timestamp = Date.parse(`${value}:00+08:00`);
    if (!Number.isFinite(timestamp) || beijingInputValue(timestamp) !== value) throw new Error("暂停结束日期或时间无效。");
    if (timestamp <= now) throw new Error("恢复时间必须晚于当前北京时间。");
    return `${value}:00+08:00`;
  }

  function formatBeijing(value) {
    if (!value) return "";
    const timestamp = Date.parse(value);
    return Number.isFinite(timestamp) ? `${beijingInputValue(timestamp).replace("T", " ")}（北京时间）` : String(value);
  }

  function statusSummary(control) {
    if (control.effective_paused) return control.remote_pause_confirmed
      ? "本软件已暂停上传"
      : "正在暂停本软件上传，等待 CloudDrive2 确认";
    return control.last_error ? "已取消暂停，CloudDrive2 暂未确认" : "本软件可以上传";
  }

  function setupControls(root) {
    const status = root.querySelector("[data-upload-status]");
    const detail = root.querySelector("[data-upload-detail]");
    const errorNode = root.querySelector("[data-upload-error]");
    const until = root.querySelector("[data-upload-until]");
    const refreshButton = root.querySelector("[data-upload-refresh]");
    const buttons = Array.from(root.querySelectorAll("[data-upload-action]"));
    let control = null;
    let generation = 0;
    let busy = false;
    let loading = false;
    let available = false;
    let serviceHealthy = true;

    function updateButtons() {
      buttons.forEach((button) => { button.disabled = busy || !available || !serviceHealthy; });
      refreshButton.disabled = busy || loading;
      root.setAttribute("aria-busy", String(busy || loading));
    }

    function showError(message) {
      errorNode.textContent = message || "";
      errorNode.classList.toggle("hidden", !message);
    }

    function render(value) {
      if (!value || value.scope !== "own_uploads") throw new Error("服务未返回上传暂停状态。");
      control = value;
      available = true;
      status.textContent = statusSummary(value);
      const reasons = { manual: "手动暂停", schedule: "正在避开 NAS 秒传", manual_and_schedule: "手动暂停，且正在避开 NAS 秒传", none: "未暂停" };
      const parts = [reasons[value.reason] || "状态待确认"];
      if (value.manual_paused) parts.push(value.manual_until ? `手动暂停到 ${formatBeijing(value.manual_until)}` : "一直暂停，直到手动取消");
      const windows = Array.isArray(value.windows) ? value.windows : [];
      parts.push(value.schedule_enabled ? `每天暂停：${windowsText(windows)}` : "未开启定时避开 NAS 秒传");
      if (value.next_transition) parts.push(`下次暂停或恢复：${formatBeijing(value.next_transition)}`);
      if (value.effective_paused && Number(value.pending_upload_count) > 0) parts.push(`还有 ${Number(value.pending_upload_count)} 个上传正在暂停`);
      if (value.queue_complete === false) parts.push("CloudDrive2 上传列表没读全，暂时无法确认是否都已暂停");
      detail.textContent = parts.join(" · ");
      showError(value.last_error || "");
      if (!serviceHealthy) {
        status.textContent = "后台服务或连接异常，上传状态待确认";
        showError("等待后台服务恢复后重新读取。");
      }
      updateButtons();
    }

    async function refresh(showToast = false) {
      if (busy || loading) return;
      const request = ++generation;
      loading = true;
      updateButtons();
      try {
        const payload = await helper().fetchJson(ENDPOINT, { signal: AbortSignal.timeout(20000) });
        if (request !== generation) return;
        render(payload.upload_control);
      } catch (error) {
        if (request !== generation) return;
        available = false;
        status.textContent = "上传控制状态暂不可确认";
        detail.textContent = control ? `上次状态：${statusSummary(control)}。等待重新读取。` : "请检查已保存的 CD2 连接配置和后台服务状态。";
        showError(error.message || "读取上传控制状态失败。");
        if (showToast) helper().notify(error.message || "读取上传控制状态失败。", true);
      } finally {
        if (request === generation) loading = false;
        updateButtons();
      }
    }

    async function applyAction(action) {
      if (busy || !available || !serviceHealthy) return;
      let body;
      try {
        body = { action: action === "resume" ? "resume" : "pause" };
        if (action === "pause-until") body.until = pauseUntilIso(until.value);
      } catch (error) {
        helper().notify(error.message, true);
        until.focus();
        return;
      }
      ++generation;
      loading = false;
      busy = true;
      updateButtons();
      try {
        const payload = await helper().fetchJson(ENDPOINT, {
          method: "POST", headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body), signal: AbortSignal.timeout(20000),
        });
        render(payload.upload_control);
        helper().notify(payload.message || statusSummary(payload.upload_control), Boolean(payload.upload_control.last_error));
      } catch (error) {
        available = false;
        status.textContent = "操作结果待确认，请刷新状态";
        showError(error.message || "上传控制操作失败。");
        helper().notify(error.message || "上传控制操作失败。", true);
      } finally {
        busy = false;
        updateButtons();
      }
    }

    buttons.forEach((button) => button.addEventListener("click", () => applyAction(button.dataset.uploadAction)));
    refreshButton.addEventListener("click", () => refresh(true));
    ["input", "change"].forEach((name) => until.addEventListener(name, (event) => event.stopPropagation()));
    window.addEventListener("coreStatusUpdated", (event) => {
      const healthy = !event.detail?.service_health || event.detail.service_health.state === "healthy";
      const recovered = healthy && !serviceHealthy;
      serviceHealthy = healthy;
      if (!healthy) {
        status.textContent = "后台服务或连接异常，上传状态待确认";
        showError(event.detail.service_health.detail || "等待后台服务恢复后重新读取。");
      }
      updateButtons();
      if (recovered) refresh();
    });
    async function poll() {
      if (!document.hidden && serviceHealthy) await refresh();
      window.setTimeout(poll, 10000);
    }
    poll();
  }

  function setupSchedule(section) {
    const form = section.closest("form");
    const enabled = form.elements.cd2_upload_schedule_enabled;
    const interval = form.elements.cd2_upload_rapid_interval_hours;
    const gap = form.elements.cd2_upload_safe_gap_hours;
    const preview = section.querySelector("[data-upload-schedule-preview]");

    function update() {
      let ok = true;
      if (!enabled.checked) preview.textContent = "未开启，不会定时暂停本软件的上传。";
      else {
        try { preview.textContent = `每天暂停：${windowsText(rapidWindows(interval.value, gap.value))}`; }
        catch (error) { preview.textContent = error.message; ok = false; }
      }
      preview.classList.toggle("text-red-700", !ok);
      return ok;
    }

    [enabled, interval, gap].forEach((node) => node.addEventListener("input", update));
    update();
    form.addEventListener("submit", (event) => {
      if (update()) return;
      event.preventDefault();
      event.stopImmediatePropagation();
      helper().notify(preview.textContent, true);
      interval.focus();
    }, true);
  }

  document.addEventListener("DOMContentLoaded", () => {
    document.getElementById("cd2-upload-manual-form")?.addEventListener("submit", (event) => event.preventDefault());
    document.querySelectorAll("[data-upload-control]").forEach(setupControls);
    document.querySelectorAll("[data-upload-schedule]").forEach(setupSchedule);
  });
})();
