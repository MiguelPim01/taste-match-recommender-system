const integer = new Intl.NumberFormat("pt-BR");
const oneDecimal = new Intl.NumberFormat("pt-BR", { minimumFractionDigits: 1, maximumFractionDigits: 1 });
const metric = new Intl.NumberFormat("pt-BR", { minimumFractionDigits: 3, maximumFractionDigits: 3 });
const clock = new Intl.DateTimeFormat("pt-BR", { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const shortClock = new Intl.DateTimeFormat("pt-BR", { hour: "2-digit", minute: "2-digit" });
const day = new Intl.DateTimeFormat("pt-BR", { day: "2-digit", month: "short", year: "numeric" });

export const formatInteger = (value: number) => integer.format(value);
export const formatStars = (value: number) => oneDecimal.format(value);
export const formatMetric = (value: number) => metric.format(value);
export const formatClock = (iso: string) => clock.format(new Date(iso));
export const formatShortClock = (iso: string) => shortClock.format(new Date(iso));

/** Today's events show the time; the Yelp history shows the date it happened. */
export function formatWhen(iso: string): string {
  const moment = new Date(iso);
  return moment.toDateString() === new Date().toDateString() ? `hoje às ${shortClock.format(moment)}` : day.format(moment);
}

export const INTERACTION_LABEL: Record<string, string> = {
  "restaurant.viewed": "Visualização",
  "restaurant.commented": "Comentário",
  "restaurant.rated": "Avaliação",
};

export const ICON_OF_TYPE: Record<string, "view" | "comment" | "rating"> = {
  "restaurant.viewed": "view",
  "restaurant.commented": "comment",
  "restaurant.rated": "rating",
};

export const SIGNAL_OF_TYPE: Record<string, "views" | "comments" | "reviews"> = {
  "restaurant.viewed": "views",
  "restaurant.commented": "comments",
  "restaurant.rated": "reviews",
};

export const REQUEST_SOURCE: Record<string, string> = {
  "kafka-streams": "Kafka Streams, ao fechar o lote de eventos",
  "seed-replay": "Carga inicial do Yelp, pedindo o primeiro treino",
  "sqlite-monitor": "Monitor SQLite da etapa 1",
  backend: "Atalho do painel",
  cli: "Linha de comando do treino",
};

/* Situations the Kafka Streams cep-processor detects (docs/trabalho_2/03). */

export const SITUATION_LABEL: Record<string, string> = {
  "critical-review": "Avaliação crítica",
  "trending-restaurant": "Restaurante em alta",
  "interest-converted": "Interesse convertido",
};

export const SITUATION_ICON: Record<string, "rating" | "flame" | "plate"> = {
  "critical-review": "rating",
  "trending-restaurant": "flame",
  "interest-converted": "plate",
};

/** How the topology reached each situation; shown under the label so the demo explains itself. */
export const SITUATION_RULE: Record<string, string> = {
  "critical-review": "filter e map, sem estado",
  "trending-restaurant": "groupByKey, janela e count",
  "interest-converted": "join com janela e relação de Allen",
};

/** The time between the two instants of a derived interval, for the Allen relation. */
export function formatSpan(startIso: string, endIso: string): string {
  const seconds = Math.max(0, Math.round((new Date(endIso).getTime() - new Date(startIso).getTime()) / 1000));
  if (seconds < 60) return plural(seconds, "segundo", "segundos");
  const minutes = Math.round(seconds / 60);
  return minutes < 60 ? plural(minutes, "minuto", "minutos") : plural(Math.round(minutes / 60), "hora", "horas");
}

export function plural(count: number, one: string, many: string): string {
  return `${formatInteger(count)} ${count === 1 ? one : many}`;
}
