import { Link, createRouter } from "@tanstack/react-router";
import { useEffect } from "react";
import { routeTree } from "./routeTree.gen";

function NotFoundPage() {
  useEffect(() => {
    const previous = document.title;
    document.title = "Page not found | ProofRig";
    return () => {
      document.title = previous;
    };
  }, []);

  return (
    <>
      <header className="mast">
        <div className="wrap">
          <Link to="/" className="wordmark" aria-label="ProofRig case introduction">
            <svg width="33" height="34" viewBox="0 0 33 34" fill="none" aria-hidden="true">
              <path fill="currentColor" fillRule="evenodd" d="M1 2h19a11 11 0 1 1 0 22h-6v8H7V17h13a4 4 0 1 0 0-8H1Z" />
              <path fill="var(--mark)" d="M1 12h16l-7 7H1Z" />
            </svg>
            ProofRig
          </Link>
          <span className="mast-context">Not found</span>
        </div>
      </header>
      <main className="wrap not-found-page" id="review" tabIndex={-1}>
        <p className="outcome mono">404</p>
        <h1 tabIndex={-1}>Page not found</h1>
        <p className="intro">
          That route does not exist in ProofRig. Return to the patch review to inspect a recorded incident or grade your
          own code.
        </p>
        <div className="actions">
          <Link className="action" to="/">
            Back to patch review
          </Link>
        </div>
      </main>
    </>
  );
}

export function getRouter() {
  return createRouter({
    routeTree,
    scrollRestoration: true,
    defaultNotFoundComponent: NotFoundPage,
  });
}

declare module "@tanstack/react-router" {
  interface Register {
    router: ReturnType<typeof getRouter>;
  }
}
