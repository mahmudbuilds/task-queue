const BROKER_URL = "http://localhost:3000";
import type { Job } from "./db";

// Define what each job type actually does
const handlers: Record<string, (payload: any) => Promise<void>> = {
  async send_email(payload) {
    console.log(`Sending email to ${payload.to}...`);
    // Simulate a slow network call (2 seconds)
    await Bun.sleep(2000);
    console.log(`Email sent to ${payload.to}`);
  },

  async always_fails(payload) {
    console.log("Running a doomed task...")
    await Bun.sleep(500)
    throw new Error("Database connection Refused!")
  },

  async slow_task(payload) {
    console.log("Starting a slow 6-second task")
    await Bun.sleep(6000)
    console.log("Slow task finished!")
  }
};

async function startWorker() {
  console.log("Worker started. Waiting for jobs...");
  while (true) {
    try {
      // 1. Ask Broker for a job
      const res = await fetch(`${BROKER_URL}/jobs/claim`, { method: "POST" });
      if (!res.ok) {
        console.error(`Failed to claim job: HTTP ${res.status}`);
        await Bun.sleep(1000);
        continue;
      }

      const { job } = (await res.json()) as { job: Job | null };

      // 2. If queue is empty, wait 1 second before checking again
      if (!job) {
        await Bun.sleep(1000);
        continue;
      }

      console.log(`Claimed job ${job.id} (${job.type}, attempt ${job.attempts})`);

      // 3. Find the matching handler and run it
      let succeeded = false;
      let jobError: unknown = null;

      try {
        const handler = handlers[job.type];
        if (!handler) {
          throw new Error(`No handler registered for job type: ${job.type}`);
        }

        const payload = JSON.parse(job.payload);
        await handler(payload);
        succeeded = true;
      } catch (err) {
        jobError = err;
      }

      // 4. Report outcome outside the handler try/catch
      if (succeeded) {
        const completeRes = await fetch(`${BROKER_URL}/jobs/${job.id}/complete`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ attempts: job.attempts }),
        });
        if (!completeRes.ok) {
          console.error(`Failed to mark job ${job.id} complete: HTTP ${completeRes.status}`);
        } else {
          console.log(`Completed job ${job.id}`);
        }
      } else {
        console.error("Error encountered while trying to handle the task", jobError);
        const errorMessage =
          jobError instanceof Error ? jobError.message : String(jobError);
        const failRes = await fetch(`${BROKER_URL}/jobs/${job.id}/fail`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ error: errorMessage, attempts: job.attempts }),
        });
        if (!failRes.ok) {
          console.error(`Failed to report failure for job ${job.id}: HTTP ${failRes.status}`);
        }
      }
    } catch (err) {
      console.error("Worker error: ", err);
      await Bun.sleep(1000);
    }
  }
}

startWorker();
