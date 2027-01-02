import styles from "./Card.module.css";
import type { ReactNode } from "react";

type CardProps = {
  children: ReactNode;
  className?: string;
};

/** Takes any content and an optional extra style, and puts it in the box that every card uses. */
export default function Card({ children, className = "" }: CardProps) {
  return (
    <section className={`${styles.card} ${className}`}>
      {children}
    </section>
  );
}