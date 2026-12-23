# Accessibility

DynamoDbLite is a library with no user interface of its own. For most people, accessibility here means its documentation and its error messages. Everyone should be able to use them, including people who use a screen reader, a braille display, magnification or voice control.

## What we aim for

- **Errors that say what to do.** An exception message names the input and what was wrong with it.
- **Readable docs.** Headings are in order, links say where they go, and a picture or diagram has a description in the text.

These are working goals. We don't claim conformance to WCAG or another standard.

## Report a barrier

Open an issue with the [accessibility form](https://github.com/msl-armory/DynamoDbLite/issues/new?template=accessibility.yml). Say what you were trying to do and what got in the way. You never need to describe a disability or share personal information.

We aim to fix a barrier that stops you from completing a task within 30 days, one that has a workaround within 60 days, and anything smaller within 90 days. If we'll miss a date, we say why on the issue and give a new one.

## Known limitations

Some [wiki](https://github.com/msl-armory/DynamoDbLite/wiki/Storage-Architecture) pages draw trees with text characters, which a screen reader reads poorly. [ARCHITECTURE.md](ARCHITECTURE.md) describes the main parts as lists.
