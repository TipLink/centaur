import { screen } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import { expect, it, vi } from "vitest";

import { renderRoute } from "@/test/utils";

import type { ScheduledTask } from "../api";
import { ScheduledTaskForm } from "./ScheduledTaskForm";

const task: ScheduledTask = {
  id: null,
  name: "Incident digest",
  prompt: "Summarize open incidents.",
  author_id: null,
  delivery_channel: null,
  delivery_mode: "dm",
  delivery_name: null,
  direct_message_user_id: "U12345678",
  cron_expression: null,
  run_at: null,
  timezone: "UTC",
  schedule_preset: "manual",
  schedule_label: "Manual only",
  custom_days: [],
  custom_time: "",
  enabled: true,
  harness: null,
  model: null,
  reasoning: null,
  next_run_at: null,
  last_run_at: null,
  last_error: null,
  created_at: null,
  updated_at: null,
};

for (const harness of [null, "nanocode", "claudecode"] as const) {
  it(`shows only current choices and preserves a saved ${harness ?? "automatic"} schedule`, async () => {
    const user = userEvent.setup();
    const onSubmit = vi.fn().mockResolvedValue(undefined);
    const record = { ...task, id: harness ? "task1" : null, harness };
    renderRoute(<ScheduledTaskForm task={record} submitLabel="Save task" onSubmit={onSubmit} />);
    const trigger = screen.getByRole("combobox", { name: "Harness" });
    await user.click(trigger);
    const options = await screen.findAllByRole("option");
    expect(options.map((option) => option.textContent)).toEqual(
      harness === "claudecode" ? ["Automatic", "Nanocode", "Claude Code"] : ["Automatic", "Nanocode"],
    );
    await user.keyboard("{Escape}");
    expect(trigger).toHaveFocus();
    await user.click(screen.getByRole("button", { name: "Save task" }));
    expect(onSubmit).toHaveBeenCalledWith(expect.objectContaining({ harness: harness ?? "" }));
  });
}
