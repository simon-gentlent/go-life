# go-life

A shared, server-side Conway's Game of Life. The Go server runs one simulation
and streams each generation to every connected browser over Server-Sent Events,
so everyone looking at it sees the same world. When the world dies out or
settles into a static pattern, it reseeds itself.

No dependencies beyond the Go standard library; the web page is embedded in the binary.

## Run locally

```sh
go run .
# open http://localhost:8080
```

## Configuration

| Variable          | Default | Meaning                                  |
|-------------------|---------|------------------------------------------|
| `PORT`            | `8080`  | HTTP port                                |
| `WIDTH`           | `80`    | Grid width in cells                      |
| `HEIGHT`          | `50`    | Grid height in cells                     |
| `TICK_MS`         | `120`   | Milliseconds between generations         |
| `DENSITY_PERCENT` | `30`    | Share of cells alive after a (re)seed    |

## Endpoints

- `GET /` – the viewer page
- `GET /events` – SSE stream of frames (JSON)
- `POST /reset` – reseed the world
- `GET /healthz` – returns `ok`
