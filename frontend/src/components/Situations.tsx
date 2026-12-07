import { loadCatalogNames, restaurantName, type DetectedSituation } from "../api";
import { SITUATION_ICON, SITUATION_LABEL, SITUATION_RULE, formatClock, formatSpan, plural } from "../format";
import { Icon } from "./Icon";
import { useEffect, useState } from "react";

// What the cep-processor found in the streams, written as a sentence instead of the JSON of the topic.

function detail(situation: DetectedSituation): string {
  const { details } = situation;
  if (situation.situation === "critical-review") return `nota ${details.stars ?? "?"} de 5`;
  if (situation.situation === "trending-restaurant") {
    const views = Number(details.view_count ?? 0);
    const window = situation.interval_start && situation.interval_end
      ? ` em ${formatSpan(situation.interval_start, situation.interval_end)}`
      : "";
    return `${plural(views, "visualização", "visualizações")}${window}`;
  }
  const stars = details.stars === undefined || details.stars === null ? "" : `nota ${details.stars} de 5`;
  const span = situation.interval_start && situation.interval_end
    ? `${stars ? ", " : ""}${formatSpan(situation.interval_start, situation.interval_end)} depois da visualização`
    : "";
  return `${stars}${span}` || "visualização seguida de avaliação positiva";
}

export function SituationCard({ situation }: { situation: DetectedSituation }) {
  const label = SITUATION_LABEL[situation.situation] ?? situation.situation;
  return (
    <article className={`situation situation-${situation.situation} severity-${situation.severity}`}>
      <p className="situation-type">
        <Icon name={SITUATION_ICON[situation.situation] ?? "cloche"} size={16} /> {label}
      </p>
      <p className="situation-place">{restaurantName(situation.restaurant_id) ?? situation.restaurant_id}</p>
      <p className="situation-detail">{detail(situation)}</p>
      <p className="situation-foot">
        <span>{formatClock(situation.detected_at)}</span>
        {situation.allen_relation && (
          <span className="situation-allen" title="Relação da álgebra de Allen verificada em occurred_at">
            {situation.allen_relation}
          </span>
        )}
      </p>
      <p className="situation-rule quiet">{SITUATION_RULE[situation.situation] ?? ""}</p>
    </article>
  );
}

/** The dashboard section: the 20 newest situations the backend projected, newest first. */
export function SituationList({ situations }: { situations: DetectedSituation[] }) {
  const [, setLoaded] = useState(false);
  useEffect(() => {
    loadCatalogNames().then(() => setLoaded(true), () => undefined);
  }, []);

  if (situations.length === 0) {
    return (
      <p className="rail-empty">
        Nenhuma situação detectada ainda. Dê nota 1 ou 2 a um restaurante, ou abra um e avalie com 4 ou 5 em
        seguida, e o processador publica a detecção no tópico detected-situations.
      </p>
    );
  }
  return (
    <ol className="situations" aria-label="Situações detectadas pelo processador CEP">
      {situations.map((situation) => (
        <li key={situation.event_id}><SituationCard situation={situation} /></li>
      ))}
    </ol>
  );
}
