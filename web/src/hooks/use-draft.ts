import { createContext, useContext, useLayoutEffect, useRef, useState, type RefObject } from "react";

export const DirtyContext = createContext<RefObject<boolean> | null>(null);



// Only keep a baseline in component memory; never persist SQL or HTML to browser storage.
export function useDraft(value: string) {
  const shell = useContext(DirtyContext);
  const [baseline, setBaseline] = useState(value);
  const reset = useRef(false);
  const [, refresh] = useState(0);
  const dirty = baseline !== value;

  useLayoutEffect(() => {
    if (reset.current) {
      reset.current = false;
      setBaseline(value);
      return;
    }
    if (!dirty) return;
    if (shell) shell.current = true;
    const warn = (event: BeforeUnloadEvent) => {
      event.preventDefault();
      event.returnValue = true;
    };
    window.addEventListener("beforeunload", warn);
    return () => {
      if (shell) shell.current = false;
      window.removeEventListener("beforeunload", warn);
    };
  });

  return {
    dirty,
    replace: () => {
      if (dirty) return false;
      reset.current = true;
      refresh(count => count + 1);
      return true;
    },
    snapshot: () => value,
    saved: setBaseline,
  };
}
