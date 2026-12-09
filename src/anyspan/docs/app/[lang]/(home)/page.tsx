import type { Metadata } from "next";
import Link from "next/link";
import { description, title } from "@/geistdocs";

export const metadata: Metadata = { title, description };

export default function HomePage() {
  return (
    <main className="mx-auto max-w-3xl px-6 py-24">
      <h1 className="mb-6 font-semibold text-4xl">anyspan</h1>
      <p className="mb-6 text-xl">{description}.</p>
      <p className="mb-8">
        Record spans, store them as JSON, and send them to your adapters.
        Use anyspan for async code and anyspan.sync for blocking code.
      </p>
      <Link className="underline" href="/docs" prefetch={true}>
        Read the documentation
      </Link>
    </main>
  );
}
