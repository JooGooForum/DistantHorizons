package com.seibel.distanthorizons.core.util.threading;

import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.function.LongSupplier;

/**
 * A non-overlapping periodic task with no dedicated thread. The timer only dispatches;
 * callbacks run on a separate, bounded pool, independent of DH's generation/IO pools.
 * There is at most one scheduled or queued invocation per registration. A full worker
 * queue delays an invocation rather than dropping it or running it on the caller.
 *
 * Owners must start tasks after initialization and close them before their resources.
 * close() cancels queued work and waits for an active callback (without holding any
 * owner locks). Callbacks must be finite and must not submit work to this pool and
 * then wait for that queued work. Generation/IO and cleanup use independent pools.
 */
public final class SharedBackgroundTask implements AutoCloseable, Runnable
{
	private static final int WORKER_COUNT = 4;
	private static final int QUEUE_CAPACITY = 256;
	private static Service service;

	private final Service owner;
	private final Runnable callback;
	private final LongSupplier delayMs;
	private final Consumer<Exception> onError;
	private ScheduledFuture<?> timer;
	private boolean closed;
	private Thread runningThread;

	private SharedBackgroundTask(Service owner, Runnable callback, LongSupplier delayMs, Consumer<Exception> onError)
	{
		this.owner = owner;
		this.callback = callback;
		this.delayMs = delayMs;
		this.onError = onError;
	}

	public static SharedBackgroundTask start(Runnable callback, long initialDelayMs, LongSupplier delayMs, Consumer<Exception> onError)
	{
		synchronized (SharedBackgroundTask.class)
		{
			if (service == null)
			{
				service = new Service();
			}
			SharedBackgroundTask task = new SharedBackgroundTask(service, callback, delayMs, onError);
			service.registrations++;
			task.schedule(initialDelayMs);
			return task;
		}
	}

	private synchronized void schedule(long delay)
	{
		if (!this.closed)
		{
			this.timer = this.owner.timer.schedule(this::dispatch, Math.max(1, delay), TimeUnit.MILLISECONDS);
		}
	}

	private synchronized void dispatch()
	{
		if (this.closed)
		{
			return;
		}
		try
		{
			this.owner.workers.execute(this);
		}
		catch (RejectedExecutionException e)
		{
			// No extra queued copies: retry this registration when workers have space.
			this.schedule(50);
		}
	}

	@Override
	public void run()
	{
		synchronized (this)
		{
			if (this.closed)
			{
				return;
			}
			this.runningThread = Thread.currentThread();
		}
		long nextDelay = 50;
		try
		{
			this.callback.run();
			nextDelay = this.delayMs.getAsLong();
		}
		catch (Exception e)
		{
			this.onError.accept(e);
		}
		finally
		{
			synchronized (this)
			{
				this.runningThread = null;
				this.notifyAll();
				this.schedule(nextDelay);
			}
		}
	}

	@Override
	public void close()
	{
		boolean interrupted = false;
		boolean release = false;
		synchronized (this)
		{
			if (!this.closed)
			{
				this.closed = true;
				release = true;
				this.timer.cancel(false);
				this.owner.workers.remove(this);
			}
			while (this.runningThread != null && this.runningThread != Thread.currentThread())
			{
				try
				{
					this.wait();
				}
				catch (InterruptedException e)
				{
					// Resource disposal must not race a callback, even on an interrupted close.
					interrupted = true;
				}
			}
		}
		if (release)
		{
			synchronized (SharedBackgroundTask.class)
			{
				if (--this.owner.registrations == 0)
				{
					this.owner.timer.shutdown();
					this.owner.workers.shutdown();
					service = null;
				}
			}
		}
		if (interrupted)
		{
			Thread.currentThread().interrupt();
		}
	}

	private static final class Service
	{
		private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(1, threadFactory("Timer"));
		private final ThreadPoolExecutor workers = new ThreadPoolExecutor(WORKER_COUNT, WORKER_COUNT,
			30, TimeUnit.SECONDS, new ArrayBlockingQueue<>(QUEUE_CAPACITY), threadFactory("Worker"));
		private int registrations;

		private Service()
		{
			this.timer.setRemoveOnCancelPolicy(true);
			this.timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
			this.workers.allowCoreThreadTimeOut(true);
		}
	}

	private static ThreadFactory threadFactory(String role)
	{
		AtomicInteger index = new AtomicInteger();
		return runnable ->
		{
			Thread thread = new Thread(runnable, "DH-Shared Background " + role + "[" + index.getAndIncrement() + "]");
			thread.setDaemon(true);
			return thread;
		};
	}
}
