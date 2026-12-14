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
  console.log("Workers started. Waiting for jobs...");
  while (true) {
    try {
      //1. Ask Broker for a job
      const res = await fetch(`${BROKER_URL}/jobs/claim`, { method: "POST" });
      const { job } = (await res.json()) as { job: Job | null };
      if (job) {
        console.log(job);
        console.log(job.id);
        console.log(job.type);
      }

      // 2. If queue is empty, wait 1 second before checking again

      if (!job) {
        await Bun.sleep(1000);
        continue;
      }

      console.log(`Claimed job ${job.id} (${job.type})`);

      //3. find the matching handler and run it
      try {
        const handler = handlers[job.type];
        if (!handler) {
          throw new Error(`No handler registered for job type: ${job.type}`);
        }

        const payload = JSON.parse(job.payload);
        await handler(payload);

        //4. Report success
        await fetch(`${BROKER_URL}/jobs/${job.id}/complete`, { method: "POST" });
        console.log(`Completed job ${job.id}`);
      } catch (err) {
        console.log("Error encountered while trying to handle the task", err)
        // Report failure
        await fetch(`${BROKER_URL}/jobs/${job.id}/fail`, {
          method: "POST",
        });
      }
    } catch (err) {
      console.error("Worker error: ", err);
      await Bun.sleep(1000);
    }
  }
}

startWorker();
