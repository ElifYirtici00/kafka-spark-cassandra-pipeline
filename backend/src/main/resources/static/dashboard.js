"use strict";

const employees = document.querySelector("#employees");
const rows = document.querySelector("#employee-rows");
const content = document.querySelector("#employee-content");
const notice = document.querySelector("#notice");
const count = document.querySelector("#employee-count");
const refreshTime = document.querySelector("#refresh-time");
const refreshButton = document.querySelector("#refresh");
const refreshLabel = document.querySelector("#refresh-label");
const autoRefresh = document.querySelector("#auto-refresh");
const interval = document.querySelector("#refresh-interval");
const money = new Intl.NumberFormat("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const dateTime = new Intl.DateTimeFormat("en", { dateStyle: "medium", timeStyle: "medium" });

let inFlight = false;
let hasSuccessfulResponse = false;
let timer;

function showNotice(kind, message) {
    notice.dataset.kind = kind;
    notice.textContent = message;
    notice.hidden = false;
}

function cell(row, field, value, label) {
    const element = document.createElement("td");
    element.className = field;
    element.setAttribute("role", "cell");
    if (label) {
        element.dataset.label = label;
    }
    if (value === null) {
        element.classList.add("missing");
        element.textContent = "—";
    } else {
        element.textContent = value;
    }
    row.append(element);
    return element;
}

function photoFallback() {
    const placeholder = document.createElement("span");
    placeholder.className = "photo-fallback";
    placeholder.textContent = "No photo";
    return placeholder;
}

function addPhoto(element, employee) {
    const expectedPath = `/api/employees/${employee.employeeId}/photo`;
    if (employee.photoUrl !== expectedPath) {
        element.replaceChildren(photoFallback());
        return;
    }
    const image = document.createElement("img");
    image.className = "avatar";
    image.alt = `Photo of ${employee.name}`;
    image.width = 46;
    image.height = 46;
    image.addEventListener("error", () => image.replaceWith(photoFallback()), { once: true });
    image.src = expectedPath;
    element.replaceChildren(image);
}

function validProfile(profile) {
    return profile && Number.isSafeInteger(profile.employeeId) && profile.employeeId > 0
        && typeof profile.name === "string"
        && (profile.managerName === null || typeof profile.managerName === "string")
        && typeof profile.department === "string"
        && Number.isFinite(profile.salary)
        && (profile.commission === null || Number.isFinite(profile.commission))
        && Number.isFinite(profile.totalExpense);
}

function render(profiles) {
    const fragment = document.createDocumentFragment();
    for (const profile of profiles) {
        const row = document.createElement("tr");
        row.setAttribute("role", "row");
        addPhoto(cell(row, "photo", ""), profile);
        cell(row, "name", profile.name);
        cell(row, "manager", profile.managerName, "Manager");
        cell(row, "salary amount", money.format(profile.salary), "Salary");
        cell(row, "commission amount", profile.commission === null ? null : money.format(profile.commission), "Commission");
        const department = document.createElement("span");
        department.className = "department-label";
        department.textContent = profile.department;
        cell(row, "department", "", "Department").append(department);
        cell(row, "total amount", money.format(profile.totalExpense), "Total Expense");
        fragment.append(row);
    }
    rows.replaceChildren(fragment);
    employees.hidden = profiles.length === 0;
    count.textContent = profiles.length;
    count.parentElement.hidden = false;
}

function scheduleRefresh() {
    clearTimeout(timer);
    if (autoRefresh.checked && !inFlight && !document.hidden) {
        timer = setTimeout(refresh, Number(interval.value) * 1000);
    }
}

async function refresh() {
    if (inFlight) {
        return;
    }
    clearTimeout(timer);
    inFlight = true;
    refreshButton.disabled = true;
    refreshLabel.textContent = "Refreshing…";
    content.setAttribute("aria-busy", "true");
    if (!hasSuccessfulResponse) {
        showNotice("loading", "Loading employees…");
    }

    try {
        const response = await fetch("/api/employees", { cache: "no-store", signal: AbortSignal.timeout(25000) });
        if (!response.ok) {
            throw new Error("Employee data unavailable");
        }
        const profiles = await response.json();
        if (!Array.isArray(profiles) || !profiles.every(validProfile)) {
            throw new Error("Invalid employee data");
        }
        render(profiles);
        const now = new Date();
        refreshTime.dateTime = now.toISOString();
        refreshTime.textContent = dateTime.format(now);
        hasSuccessfulResponse = true;
        if (profiles.length) {
            notice.hidden = true;
        } else {
            showNotice("empty", "No employees are available.");
        }
    } catch {
        if (hasSuccessfulResponse) {
            showNotice("stale", "Refresh failed. Showing the last successful data. Try refreshing again.");
        } else {
            showNotice("error", "Employee data is unavailable. Check the project services and try refreshing again.");
        }
    } finally {
        inFlight = false;
        refreshButton.disabled = false;
        refreshLabel.textContent = "Refresh";
        content.setAttribute("aria-busy", "false");
        scheduleRefresh();
    }
}

refreshButton.addEventListener("click", refresh);
autoRefresh.addEventListener("change", scheduleRefresh);
interval.addEventListener("change", scheduleRefresh);
document.addEventListener("visibilitychange", scheduleRefresh);
refresh();
