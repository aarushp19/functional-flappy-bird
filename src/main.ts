/**
 * Inside this file you will use the classes and functions from rx.js
 * to add visuals to the svg element in index.html, animate them, and make them interactive.
 *
 * Study and complete the tasks in observable exercises first to get ideas.
 *
 * Course Notes showing Asteroids in FRP: https://tgdwyer.github.io/asteroids/
 *
 * You will be marked on your functional programming style
 * as well as the functionality that you implement.
 *
 * Document your code!
 */

import "./style.css";

import {
    Observable,
    catchError,
    filter,
    fromEvent,
    interval,
    map,
    scan,
    switchMap,
    mergeMap,
    take,
    from,
    timer,
    pipe,
    merge,
    takeWhile,
    startWith,
    exhaustMap,
} from "rxjs";
import { fromFetch } from "rxjs/fetch";

/** Constants */

const Viewport = {
    CANVAS_WIDTH: 600,
    CANVAS_HEIGHT: 400,
    CANVAS_FAR_LEFT: 0,
    CANVAS_TOP: 0,
} as const;

const Birb = {
    WIDTH: 42,
    HEIGHT: 30,
} as const;

const Constants = {
    PIPE_WIDTH: 50,
    TICK_RATE_MS: 100, // Might need to change this!
    PIPE_VELOCITY: 20,
    GRAVITY: 5,
    JUMP_VELOCITY: -15,
    BIRD_X_COORD: Viewport.CANVAS_WIDTH * 0.3 - Birb.WIDTH / 2,
    NUM_LIVES: 3,
} as const;

// Lazy sequence of random numbers
type LazySequence<T> = {
    value: T;
    next: () => LazySequence<T>;
};

abstract class RNG {
    private static m = 0x80000000; // 2^31
    private static a = 1103515245;
    private static c = 12345;

    public static hash(seed: number): number {
        return (RNG.a * seed + RNG.c) % RNG.m;
    }

    public static scale(hash: number): number {
        return hash / (RNG.m - 1); // in [0, 1]
    }
}

/**
 * Lazy infinite sequence of random numbers in [-1, 1].
 * Each step contains the value + a thunk to compute the next step.
 *
 * @param seed starting seed
 */
function rngSequence(seed: number): LazySequence<number> {
    const nextHash = RNG.hash(seed);
    return {
        value: RNG.scale(nextHash),
        next: () => rngSequence(nextHash),
    };
}

// User input

type Key = "Space";

// State processing

// object to store data about each pipe:
type Pipe = Readonly<{
    id: string;
    gap_y: number;
    gap_height: number;
    time: number;
    x: number;
}>;

// Bird object:
type Bird = Readonly<{
    y: number;
    velocity: number;
}>;

type State = Readonly<{
    time: number;
    totalNumPipes: number;
    pipes: ReadonlyArray<Pipe>;
    pipesToDelete: ReadonlyArray<Pipe>;
    pipesPassed: ReadonlyArray<string>;
    pipesCollided: ReadonlyArray<string>;
    pipeCount: number;
    bird: Bird;
    lives: number;
    score: number;
    rng: LazySequence<number>;
    gameEnd: boolean;
}>;

const initialBird: Bird = {
    y: Viewport.CANVAS_HEIGHT / 2 - Birb.HEIGHT / 2,
    velocity: 0,
};

const initialState: State = {
    time: 0,
    totalNumPipes: 0,
    pipes: [],
    pipesToDelete: [],
    pipesPassed: [],
    pipesCollided: [],
    pipeCount: 0,
    bird: initialBird,
    lives: Constants.NUM_LIVES,
    score: 0,
    rng: rngSequence(4312),
    gameEnd: false,
};

// passage of time for the bird:
const birdTick = (oldBird: Bird): Bird => ({
    y: oldBird.y + oldBird.velocity,
    velocity: oldBird.velocity + Constants.GRAVITY,
});

// functions to move pipes and prepare them to be deleted when they reach the edge
const pipesTick = (oldPipes: ReadonlyArray<Pipe>): ReadonlyArray<Pipe> =>
    oldPipes
        // leave out pipes that have reached the far left of
        .filter(aPipe => aPipe.x >= Viewport.CANVAS_FAR_LEFT)

        // move the pipes
        .map(aPipe => ({
            ...aPipe,
            x: aPipe.x - Constants.PIPE_VELOCITY,
        }));

// filters for pipes that have reached the far left of the canvas and should be deleted
const checkPipesForDeletion = (
    oldPipes: ReadonlyArray<Pipe>,
): ReadonlyArray<Pipe> =>
    oldPipes.filter(aPipe => aPipe.x <= Viewport.CANVAS_FAR_LEFT);

// utilities for pipe collissions

// finds all pipes where the bird is colliding with the bottom pipe:
const getBottomCollidingPipes = (state: State): ReadonlyArray<Pipe> =>
    state.pipes.filter(
        aPipe =>
            Math.abs(aPipe.x - Constants.BIRD_X_COORD) <
                0.5 * (Constants.PIPE_WIDTH + Birb.WIDTH) &&
            state.bird.y + 0.5 * Birb.HEIGHT >
                Viewport.CANVAS_HEIGHT *
                    (aPipe.gap_y + 0.5 * aPipe.gap_height) &&
            !state.pipesCollided.includes(aPipe.id),
    );

const getTopCollidingPipes = (state: State): ReadonlyArray<Pipe> =>
    state.pipes.filter(
        aPipe =>
            Math.abs(aPipe.x - Constants.BIRD_X_COORD) <
                0.5 * (Constants.PIPE_WIDTH + Birb.WIDTH) &&
            state.bird.y <
                Viewport.CANVAS_HEIGHT *
                    (aPipe.gap_y - 0.5 * aPipe.gap_height) &&
            !state.pipesCollided.includes(aPipe.id),
    );

// handle collisions with pipes:
const handlePipeCollissions = (oldState: State): State => {
    // filter for whether or not touching pipe (including bottom/top of pipe), NOTE: we check if bird already
    // collided with pipe so that we dont have the same collission over multiple ticks
    const bottomCollidingPipes = getBottomCollidingPipes(oldState);
    const topCollidingPipes = getTopCollidingPipes(oldState);

    if (bottomCollidingPipes.length >= 1) {
        // give bird random velocity upwards
        const rand = oldState.rng.value;

        const newBird = {
            ...oldState.bird,
            velocity: rand * -30,
        };

        // add ID of the collission to next states pipesCollided
        const bottomCollideIDs = bottomCollidingPipes.map(aPipe => aPipe.id);

        const newPipesCollided = [
            ...oldState.pipesCollided,
            ...bottomCollideIDs,
        ];

        return {
            ...oldState,
            pipesCollided: newPipesCollided,
            bird: newBird,
            rng: oldState.rng.next(),
            lives: oldState.lives - 1,
        };
    } else if (topCollidingPipes.length >= 1) {
        // give bird random velocity downwwards
        const rand = oldState.rng.value;

        const newBird = {
            ...oldState.bird,
            velocity: rand * 15,
        };

        // add ID of the collission to next states pipesCollided
        const topCollideIDs = topCollidingPipes.map(aPipe => aPipe.id);

        const newPipesCollided = [...oldState.pipesCollided, ...topCollideIDs];

        return {
            ...oldState,
            pipesCollided: newPipesCollided,
            bird: newBird,
            rng: oldState.rng.next(),
            lives: oldState.lives - 1,
        };
    } else {
        // update score if pipe behind bird but not collided with
        const pipesDodged = oldState.pipes.filter(
            aPipe =>
                aPipe.x - Constants.BIRD_X_COORD < -Birb.WIDTH &&
                !oldState.pipesCollided.includes(aPipe.id) &&
                !oldState.pipesPassed.includes(aPipe.id),
        );

        const totalPipesDodged = pipesDodged.reduce(sum => sum + 1, 0);

        const dodgedIDs = pipesDodged.map(aPipe => aPipe.id);
        const newPipesPassed = [...oldState.pipesPassed, ...dodgedIDs];

        return {
            ...oldState,
            pipesPassed: newPipesPassed,
            score: oldState.score + totalPipesDodged,
        };
    }
};

const handleCanvasCollissions = (oldState: State): State => {
    // collisions with top of canvas
    if (oldState.bird.y < Viewport.CANVAS_TOP) {
        // give bird random velocity downwards
        const rand = oldState.rng.value;

        const newBird = {
            ...oldState.bird,
            y: Viewport.CANVAS_TOP + Birb.HEIGHT,
            velocity: rand * 30,
        };

        return {
            ...oldState,
            bird: newBird,
            rng: oldState.rng.next(),
            lives: oldState.lives - 1,
        };

        // collissions with bottom of canvas
    } else if (oldState.bird.y + Birb.HEIGHT > Viewport.CANVAS_HEIGHT) {
        // give bird random velocity downwards
        const rand = oldState.rng.value;

        const newBird = {
            ...oldState.bird,
            y: Viewport.CANVAS_HEIGHT - Birb.HEIGHT,
            velocity: rand * -30,
        };

        return {
            ...oldState,
            bird: newBird,
            rng: oldState.rng.next(),
            lives: oldState.lives - 1,
        };
    } else {
        return {
            ...oldState,
        };
    }
};

const checkGameOver = (oldState: State): State => {
    // game over if all pipes passed or if out of lives
    if (
        (oldState.pipesCollided.length + oldState.pipesPassed.length >=
            oldState.totalNumPipes &&
            oldState.pipesCollided.length + oldState.pipesPassed.length > 0) ||
        oldState.lives <= 0
    ) {
        return {
            ...oldState,
            gameEnd: true,
        };
    } else {
        return {
            ...oldState,
        };
    }
};

/**
 * Updates the state by proceeding with one time step.
 *
 * @param s Current state
 * @returns Updated state
 */
const tick = (s: State): State => {
    const baseMovementApplied = {
        ...s,
        time: s.time + Constants.TICK_RATE_MS,
        pipes: pipesTick(s.pipes),
        pipesToDelete: checkPipesForDeletion(s.pipes),
        bird: birdTick(s.bird),
    };

    const pipeCollissionsAdded = handlePipeCollissions(baseMovementApplied);

    const canvasCollissionsAdded =
        handleCanvasCollissions(pipeCollissionsAdded);

    const gameOverChecked = checkGameOver(canvasCollissionsAdded);

    console.log(gameOverChecked);
    return gameOverChecked;
};

// Rendering (side effects)

/**
 * Brings an SVG element to the foreground.
 * @param elem SVG element to bring to the foreground
 */
const bringToForeground = (elem: SVGElement): void => {
    elem.parentNode?.appendChild(elem);
};

/**
 * Displays a SVG element on the canvas. Brings to foreground.
 * @param elem SVG element to display
 */
const show = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "visible");
    bringToForeground(elem);
};

/**
 * Hides a SVG element on the canvas.
 * @param elem SVG element to hide
 */
const hide = (elem: SVGElement): void => {
    elem.setAttribute("visibility", "hidden");
};

/**
 * Creates an SVG element with the given properties.
 *
 * See https://developer.mozilla.org/en-US/docs/Web/SVG/Element for valid
 * element names and properties.
 *
 * @param namespace Namespace of the SVG element
 * @param name SVGElement name
 * @param props Properties to set on the SVG element
 * @returns SVG element
 */
const createSvgElement = (
    namespace: string | null,
    name: string,
    props: Record<string, string> = {},
): SVGElement => {
    const elem = document.createElementNS(namespace, name) as SVGElement;
    Object.entries(props).forEach(([k, v]) => elem.setAttribute(k, v));
    return elem;
};

const render = (): ((s: State) => void) => {
    // Canvas elements
    const gameOver = document.querySelector("#gameOver") as SVGElement;
    const container = document.querySelector("#main") as HTMLElement;

    // Text fields
    const livesText = document.querySelector("#livesText") as HTMLElement;
    const scoreText = document.querySelector("#scoreText") as HTMLElement;

    const svg = document.querySelector("#svgCanvas") as SVGSVGElement;

    svg.setAttribute(
        "viewBox",
        `0 0 ${Viewport.CANVAS_WIDTH} ${Viewport.CANVAS_HEIGHT}`,
    );
    /**
     * Renders the current state to the canvas.
     *
     * In MVC terms, this updates the View using the Model.
     *
     * @param s Current state
     */
    return (s: State) => {
        // Add birb to the main grid canvas
        const createBirdView = () => {
            const bird = createSvgElement(svg.namespaceURI, "image", {
                href: "assets/birb.png",
                x: `${Constants.BIRD_X_COORD}`,
                y: `${Viewport.CANVAS_HEIGHT / 2 - Birb.HEIGHT / 2}`,
                width: `${Birb.WIDTH}`,
                height: `${Birb.HEIGHT}`,
            });
            bird.setAttribute("id", "bird");
            svg.appendChild(bird);
        };

        const bird = svg.getElementById("bird") || createBirdView();
        bird.setAttribute("y", `${s.bird.y}`);

        // each of the pipes are rendered:
        s.pipes.forEach(aPipe => {
            // functions to create pipe views:
            const createPipeTopView = () => {
                const pipeTop = createSvgElement(svg.namespaceURI, "rect", {
                    x: `${aPipe.x}`,
                    y: "0",
                    width: `${Constants.PIPE_WIDTH}`,
                    height: `${Viewport.CANVAS_HEIGHT * (aPipe.gap_y - aPipe.gap_height / 2)}`,
                    fill: "green",
                });
                pipeTop.setAttribute("id", `${aPipe.id}top`);
                svg.appendChild(pipeTop);
                return pipeTop;
            };

            const createPipeBottomView = () => {
                const pipeBottom = createSvgElement(svg.namespaceURI, "rect", {
                    x: `${aPipe.x}`,
                    y: `${Viewport.CANVAS_HEIGHT * (aPipe.gap_y + aPipe.gap_height / 2)}`,
                    width: `${Constants.PIPE_WIDTH}`,
                    height: `${Viewport.CANVAS_HEIGHT - Viewport.CANVAS_HEIGHT * (aPipe.gap_y + aPipe.gap_height / 2)}`,
                    fill: "green",
                });
                pipeBottom.setAttribute("id", `${aPipe.id}bottom`);
                svg.appendChild(pipeBottom);
                return pipeBottom;
            };

            // either update an existing pipe object or create a new one using the functions above
            const pipeTop =
                document.getElementById(`${aPipe.id}top`) ||
                createPipeTopView();
            pipeTop.setAttribute("x", `${aPipe.x}`);

            const pipeBottom =
                document.getElementById(`${aPipe.id}bottom`) ||
                createPipeBottomView();
            pipeBottom.setAttribute("x", `${aPipe.x}`);
        });

        // delete pipes that require deletion:
        s.pipesToDelete.forEach(aPipe => {
            const pipeTop = document.getElementById(`${aPipe.id}top`);
            const pipeBottom = document.getElementById(`${aPipe.id}bottom`);

            if (pipeTop) svg.removeChild(pipeTop);
            if (pipeBottom) svg.removeChild(pipeBottom);
        });

        // update lives and score counters:
        livesText.textContent = `${s.lives}`;
        scoreText.textContent = `${s.score}`;

        if (s.gameEnd) {
            show(gameOver);
            s.pipes.forEach(aPipe => {
                const pipeTop = document.getElementById(`${aPipe.id}top`);
                const pipeBottom = document.getElementById(`${aPipe.id}bottom`);

                if (pipeTop) svg.removeChild(pipeTop);
                if (pipeBottom) svg.removeChild(pipeBottom);
            });
        } else {
            hide(gameOver);
        }
    };
};

const jump = (oldBird: Bird): Bird => ({
    ...oldBird,
    velocity: Constants.JUMP_VELOCITY,
});

export const state$ = (csvContents: string): Observable<State> => {
    // parse CSV
    const allPipes = csvContents
        .trim()
        .split("\n")
        .slice(1) // skip the heading row
        .map(line => {
            const [gap_y, gap_height, time] = line.split(",");
            return {
                gap_y: Number(gap_y),
                gap_height: Number(gap_height),
                time: Number(time),
                x: Viewport.CANVAS_WIDTH,
            };
        });

    /** User input */

    const key$ = fromEvent<KeyboardEvent>(document, "keydown");
    const fromKey = (keyCode: Key) =>
        key$.pipe(
            filter(e => e.code === keyCode && !e.repeat),
            map(
                () =>
                    (s: State): State => ({
                        ...s,
                        bird: jump(s.bird),
                    }),
            ),
        );

    // /** Determines the rate of time steps */

    const tick$ = interval(Constants.TICK_RATE_MS).pipe(
        map(
            () =>
                (s: State): State =>
                    tick(s),
        ), // turn each number into a reducer
    );

    /** Pipe spawn reducer stream */
    const spawn$ = from(allPipes).pipe(
        mergeMap(aPipe =>
            timer(aPipe.time * 1000).pipe(
                map(() => (s: State): State => {
                    const newPipe = { ...aPipe, id: `pipe${s.pipeCount}` };
                    return {
                        ...s,
                        pipes: [...s.pipes, newPipe], // append this pipe
                        pipeCount: s.pipeCount + 1,
                        totalNumPipes: allPipes.length,
                    };
                }),
            ),
        ),
    );

    /** Merge both reducer streams into one */
    return merge(tick$, spawn$, fromKey("Space")).pipe(
        scan((s, reducer) => reducer(s), initialState),
        takeWhile(s => !s.gameEnd, true),
    );
};

// The following simply runs your main function on window load.  Make sure to leave it in place.
// You should not need to change this, beware if you are.
if (typeof window !== "undefined") {
    const { protocol, hostname, port } = new URL(import.meta.url);
    const baseUrl = `${protocol}//${hostname}${port ? `:${port}` : ""}`;
    const csvUrl = `${baseUrl}/assets/map.csv`;

    // Get the file from URL
    const csv$ = fromFetch(csvUrl).pipe(
        switchMap(response => {
            if (response.ok) {
                return response.text();
            } else {
                throw new Error(`Fetch error: ${response.status}`);
            }
        }),
        catchError(err => {
            console.error("Error fetching the CSV file:", err);
            throw err;
        }),
    );

    // Observable: wait for first user click
    const click$ = fromEvent(document.body, "mousedown");

    csv$.pipe(
        switchMap(contents =>
            // start a game on the first click, ignore further clicks
            // until the current game (state$) completes on gameEnd.
            click$.pipe(exhaustMap(() => state$(contents))),
        ),
    ).subscribe(render());
}
