import { HeadlessElement } from "../utils/element.js";

class ProgressBar extends HeadlessElement {
  static get observedAttributes() {
    return ["progress", "total", "pending", "complete", "failed"];
  }

  init() {
    this.pollInterval = null;
    this.render();
    this.startPolling();
  }

  disconnectedCallback() {
    this.stopPolling();
  }

  attributeChangedCallback() {
    this.render();
  }

  get progress() {
    return parseFloat(this.getAttribute("progress")) || 0;
  }

  get total() {
    return parseInt(this.getAttribute("total")) || 0;
  }

  get pending() {
    return parseInt(this.getAttribute("pending")) || 0;
  }

  get complete() {
    return parseInt(this.getAttribute("complete")) || 0;
  }

  get failed() {
    return parseInt(this.getAttribute("failed")) || 0;
  }

  get progressUrl() {
    return this.getAttribute("progress-url") || "/tasks/progress";
  }

  startPolling() {
    this.stopPolling();
    this.pollInterval = setInterval(() => this.fetchProgress(), 2000);
  }

  stopPolling() {
    if (this.pollInterval) {
      clearInterval(this.pollInterval);
      this.pollInterval = null;
    }
  }

  async fetchProgress() {
    try {
      const response = await fetch(this.progressUrl);
      if (response.ok) {
        const data = await response.json();
        this.setAttribute("progress", data.progress);
        this.setAttribute("total", data.total);
        this.setAttribute("pending", data.pending);
        this.setAttribute("complete", data.complete);
        this.setAttribute("failed", data.failed);
        this.render();

        if (data.pending === 0 && data.total > 0) {
          this.stopPolling();
        }
      }
    } catch (error) {
      console.error("Failed to fetch progress:", error);
    }
  }

  render() {
    const progressPercent = Math.round(this.progress * 100);
    const hasActivity = this.total > 0;

    this.innerHTML = `
      <div class="progress-container ${hasActivity ? '' : 'd-hide'}">
        <div class="progress-header">
          <span class="progress-label">Snapshot Progress</span>
          <span class="progress-stats">
            ${this.complete} / ${this.total} complete
            ${this.failed > 0 ? ` (<span class="text-error">${this.failed} failed</span>)` : ''}
          </span>
        </div>
        <div class="progress-bar">
          <div class="progress-fill" style="width: ${progressPercent}%"></div>
        </div>
        <div class="progress-details">
          <span class="progress-pending">Pending: ${this.pending}</span>
          ${this.failed > 0 ? `
            <button class="btn btn-sm btn-retry-failed" type="button">
              Retry ${this.failed} failed
            </button>
          ` : ''}
        </div>
      </div>
    `;

    const retryButton = this.querySelector(".btn-retry-failed");
    if (retryButton) {
      retryButton.addEventListener("click", () => this.retryFailed());
    }
  }

  async retryFailed() {
    try {
      const response = await fetch("/tasks/retry-failed-snapshots", {
        method: "POST",
        headers: {
          "X-CSRFToken": this.getCsrfToken(),
        },
      });

      if (response.ok) {
        this.setAttribute("failed", "0");
        this.fetchProgress();
      }
    } catch (error) {
      console.error("Failed to retry snapshots:", error);
    }
  }

  getCsrfToken() {
    const cookie = document.cookie
      .split("; ")
      .find((row) => row.startsWith("csrftoken="));
    return cookie ? cookie.split("=")[1] : "";
  }
}

customElements.define("ld-progress-bar", ProgressBar);
