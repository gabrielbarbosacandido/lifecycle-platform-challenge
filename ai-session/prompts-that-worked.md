# Prompt patterns that worked on this project

Notes-to-self about which prompt shapes produced useful Claude output
during the challenge. Kept here mostly for my own future reference.

## "Stress-test this idea" beats "what should I do?"

When I wanted Claude to push back, the prompt that worked was:

> I'm leaning toward X for reason Y. Stress-test that.

That gave me explicit pros + cons. The prompt that *didn't* work was:

> Should I do X or Y?

Open-ended comparison prompts produced both-sides-itis: Claude listed
tradeoffs of each option without ranking them. Useful for catalogues,
useless for decisions. Anchoring with my preferred option forced
Claude to argue for or against a specific position.

## "Sketch it, I'll iterate" for code

The prompt that worked for boilerplate:

> Sketch the campaign sender per these requirements. Pure function, no
> Airflow imports. Show me a rough cut and I'll mark it up.

The prompt that *didn't* work:

> Write the campaign sender that satisfies the brief.

The first version invites a draft I'll edit. The second invites the
"final answer" — and Claude over-engineers when asked for a final
answer. The first version produced 80 lines of plausible code; the
second produced 200 lines with caching, async fallback, an event
emitter, and a CLI wrapper.

## Anchor the dialect/version up front

I burned twenty minutes rewriting Snowflake SQL into BigQuery because I
forgot to say "BigQuery" in a prompt. Same thing with Airflow: the
`schedule_interval`-vs-`schedule` confusion happened twice before I
started every DAG-related prompt with "I'm on Airflow 3.0.x."

Cheap fix: put the dialect/version in the *first sentence* of the
prompt, every time. Even if the project context already implies it.

## "What am I missing?" for tests

The pattern that worked:

> I have these test cases [list]. What am I missing?

This gave Claude something concrete to extend. The pattern that didn't:

> Write tests for this module.

Open-ended test-writing produced a kitchen sink — Claude tested every
function it could find, including private helpers I didn't want
exercised at that level. Listing what I had narrowed the surface and
got useful gap-fill.

## Reject loudly, not silently

When I rejected a Claude suggestion, the work went better if I told
Claude *why* I was rejecting it. Without a reason, the next prompt
often got a near-identical re-suggestion. With a reason ("I don't
want tenacity here because the algorithm is the artifact"), Claude
adapted for the rest of the session.

## Don't ask for opinions on architectural calls

I noticed that prompts of the form "is medallion the right call here?"
got hedged answers — Claude doesn't know my team, my volume, my
roadmap. The decision is mine. What I asked Claude for instead was:

> Given that I've picked medallion, what would you put in silver vs
> gold for these specific tables?

Concrete, scoped, useful. Architectural opinions from a model that
hasn't seen my org chart aren't worth much.
