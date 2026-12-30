import Card from "../ui/Card";
import styles from "./MessageCard.module.css";
import { Button } from '@mantine/core';
import { useNavigate } from "react-router-dom";

type MessageCardProps = {
  title: string;
  text: string;
};

// shown in place of the dashboard, with a way back to search
export default function MessageCard({ title, text }: MessageCardProps) {

  const navigate = useNavigate();

  return (
    <Card className={styles.messageCard}>
      <h2>{title}</h2>
      <p>{text}</p>
      <Button color="#2563EB" radius="xl" onClick={() => navigate("/")}>
        Back to search
      </Button>
    </Card>
  );
}
