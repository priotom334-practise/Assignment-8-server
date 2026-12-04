import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import express from "express";
import multer from "multer";
import { ObjectId } from "mongodb";

const eventTypes = new Set([
  "Cleanup",
  "Plantation",
  "Donation",
  "Food Drive",
  "Community Gathering",
  "Other",
]);
const maxThumbnailSize = 5 * 1024 * 1024;
const uploadThumbnail = multer({
  storage: multer.memoryStorage(),
  limits: {
    fileSize: maxThumbnailSize,
    files: 1,
    fields: 8,
    fieldSize: 64 * 1024,
  },
});

function eventTimeIsValid(value) {
  if (typeof value !== "string" || !/^\d{2}:\d{2}$/.test(value)) {
    return false;
  }

  const [hours, minutes] = value.split(":").map(Number);
  const totalMinutes = hours * 60 + minutes;
  return (
    minutes < 60 &&
    totalMinutes >= 9 * 60 &&
    totalMinutes <= 20 * 60 &&
    (totalMinutes - 9 * 60) % 30 === 0
  );
}

function validateEventFields(body) {
  const title = typeof body.title === "string" ? body.title.trim() : "";
  const description =
    typeof body.description === "string" ? body.description.trim() : "";
  const eventType = body.eventType;
  const location = typeof body.location === "string" ? body.location.trim() : "";
  const eventDate =
    typeof body.eventDate === "string" ? new Date(body.eventDate) : null;

  if (title.length < 3 || title.length > 120) {
    return { error: "Title must be between 3 and 120 characters." };
  }
  if (description.length < 10 || description.length > 5000) {
    return { error: "Description must be between 10 and 5,000 characters." };
  }
  if (typeof eventType !== "string" || !eventTypes.has(eventType)) {
    return { error: "Choose a valid event type." };
  }
  if (location.length < 2 || location.length > 200) {
    return { error: "Location must be between 2 and 200 characters." };
  }
  if (
    !eventDate ||
    Number.isNaN(eventDate.getTime()) ||
    eventDate.getTime() <= Date.now()
  ) {
    return { error: "The event date must be in the future." };
  }
  if (!eventTimeIsValid(body.eventTime)) {
    return { error: "Choose a valid event time." };
  }

  return {
    fields: { title, description, eventType, location, eventDate },
  };
}

function serializeEvent(event) {
  return {
    id: event._id.toHexString(),
    title: event.title,
    description: event.description,
    eventType: event.eventType,
    thumbnailUrl: event.thumbnailUrl,
    location: event.location,
    eventDate: event.eventDate.toISOString(),
    participantCount: event.joinedUserIds?.length ?? 0,
  };
}

function getImageContentType(buffer) {
  if (
    buffer.length >= 3 &&
    buffer[0] === 0xff &&
    buffer[1] === 0xd8 &&
    buffer[2] === 0xff
  ) {
    return "image/jpeg";
  }
  if (
    buffer.length >= 8 &&
    buffer.subarray(0, 8).equals(
      Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    )
  ) {
    return "image/png";
  }
  if (
    buffer.length >= 12 &&
    buffer.toString("ascii", 0, 4) === "RIFF" &&
    buffer.toString("ascii", 8, 12) === "WEBP"
  ) {
    return "image/webp";
  }
  return null;
}

function getObjectId(value) {
  return /^[a-f\d]{24}$/i.test(value) ? new ObjectId(value) : null;
}

function handleThumbnailUpload(req, res, next) {
  uploadThumbnail.single("thumbnail")(req, res, (error) => {
    if (!error) return next();
    if (error instanceof multer.MulterError) {
      const status = error.code === "LIMIT_FILE_SIZE" ? 413 : 400;
      const message =
        error.code === "LIMIT_FILE_SIZE"
          ? "Event thumbnails must be 5 MB or smaller."
          : "Choose one valid event thumbnail.";
      return res.status(status).json({ error: message });
    }
    return next(error);
  });
}

export function createEventsRouter({
  eventsCollection,
  thumbnailBucket,
  authenticate,
  verifyOrigin,
}) {
  const router = express.Router();

  router.get("/", async (_req, res) => {
    const events = await eventsCollection
      .find({ eventDate: { $gt: new Date() } })
      .sort({ eventDate: 1 })
      .limit(100)
      .toArray();
    return res.json({ events: events.map(serializeEvent) });
  });

  router.post(
    "/",
    verifyOrigin,
    authenticate,
    handleThumbnailUpload,
    async (req, res) => {
      const validation = validateEventFields(req.body ?? {});
      if (validation.error) {
        return res.status(400).json({ error: validation.error });
      }

      const thumbnailFile =
        req.file && req.file.size > 0 ? req.file : null;
      let thumbnailUrl =
        typeof req.body.thumbnailUrl === "string"
          ? req.body.thumbnailUrl.trim()
          : "";

      if (thumbnailFile) {
        const contentType = getImageContentType(thumbnailFile.buffer);
        if (!contentType || thumbnailFile.mimetype !== contentType) {
          return res
            .status(415)
            .json({ error: "Upload a valid JPG, PNG, or WebP image." });
        }
      } else {
        let parsedThumbnailUrl;
        try {
          parsedThumbnailUrl = new URL(thumbnailUrl);
        } catch {
          return res.status(400).json({
            error: "Choose a thumbnail image or enter a valid image URL.",
          });
        }
        if (
          thumbnailUrl.length > 2048 ||
          (parsedThumbnailUrl.protocol !== "http:" &&
            parsedThumbnailUrl.protocol !== "https:")
        ) {
          return res.status(400).json({
            error: "Choose a thumbnail image or enter a valid image URL.",
          });
        }
      }

      let thumbnailId = null;
      try {
        if (thumbnailFile) {
          const contentType = getImageContentType(thumbnailFile.buffer);
          const uploadStream = thumbnailBucket.openUploadStream(
            `event-thumbnail-${req.user.id}-${Date.now()}`,
            { metadata: { contentType } },
          );
          thumbnailId = uploadStream.id;
          await pipeline(Readable.from([thumbnailFile.buffer]), uploadStream);
          thumbnailUrl = `/api/events/images/${thumbnailId.toHexString()}`;
        }

        const document = {
          ...validation.fields,
          thumbnailUrl,
          createdByUserId: req.user.id,
          createdByEmail: req.user.email,
          createdAt: new Date(),
          joinedUserIds: [],
        };
        const result = await eventsCollection.insertOne(document);
        return res.status(201).json({
          event: serializeEvent({ ...document, _id: result.insertedId }),
        });
      } catch (error) {
        if (thumbnailId) {
          try {
            await thumbnailBucket.delete(thumbnailId);
          } catch (cleanupError) {
            console.error(
              "Unable to clean up an event thumbnail after creation failed.",
              cleanupError,
            );
          }
        }
        throw error;
      }
    },
  );

  router.get("/managed", authenticate, async (req, res) => {
    const events = await eventsCollection
      .find({ createdByUserId: req.user.id })
      .sort({ eventDate: 1 })
      .limit(100)
      .toArray();
    return res.json({ events: events.map(serializeEvent) });
  });

  router.get("/joined", authenticate, async (req, res) => {
    const events = await eventsCollection
      .find({
        eventDate: { $gt: new Date() },
        joinedUserIds: req.user.id,
      })
      .sort({ eventDate: 1 })
      .limit(100)
      .toArray();
    return res.json({
      events: events.map((event) => ({
        ...serializeEvent(event),
        isJoined: true,
      })),
    });
  });

  router.get("/images/:fileId", async (req, res) => {
    const fileId = getObjectId(req.params.fileId);
    if (!fileId) {
      return res.status(404).json({ error: "Image not found." });
    }

    const [file] = await thumbnailBucket
      .find({ _id: fileId })
      .limit(1)
      .toArray();
    if (!file) {
      return res.status(404).json({ error: "Image not found." });
    }

    const contentType = file.metadata?.contentType;
    if (!["image/jpeg", "image/png", "image/webp"].includes(contentType)) {
      return res.status(404).json({ error: "Image not found." });
    }

    res.type(contentType);
    res.set("Cache-Control", "public, max-age=31536000, immutable");
    await pipeline(thumbnailBucket.openDownloadStream(fileId), res);
  });

  router.get("/:eventId", authenticate, async (req, res) => {
    const eventId = getObjectId(req.params.eventId);
    if (!eventId) {
      return res.status(404).json({ error: "Event not found." });
    }

    const event = await eventsCollection.findOne({
      _id: eventId,
      eventDate: { $gt: new Date() },
    });
    if (!event) {
      return res.status(404).json({ error: "Event not found." });
    }
    return res.json({
      event: {
        ...serializeEvent(event),
        isCreator: event.createdByUserId === req.user.id,
        isJoined: (event.joinedUserIds ?? []).includes(req.user.id),
      },
    });
  });

  router.patch("/:eventId", verifyOrigin, authenticate, async (req, res) => {
    const eventId = getObjectId(req.params.eventId);
    if (!eventId) {
      return res.status(404).json({ error: "Event not found." });
    }

    const validation = validateEventFields(req.body ?? {});
    if (validation.error) {
      return res.status(400).json({ error: validation.error });
    }

    const now = new Date();
    const result = await eventsCollection.updateOne(
      {
        _id: eventId,
        createdByUserId: req.user.id,
        eventDate: { $gt: now },
      },
      { $set: validation.fields },
    );

    if (result.matchedCount === 0) {
      const event = await eventsCollection.findOne(
        { _id: eventId, createdByUserId: req.user.id },
        { projection: { eventDate: 1 } },
      );
      if (!event) {
        return res.status(404).json({ error: "Event not found." });
      }
      return res.status(409).json({
        error: "This event has already started and can no longer be edited.",
      });
    }

    return res.json({ success: true });
  });

  router.delete(
    "/:eventId/join",
    verifyOrigin,
    authenticate,
    async (req, res) => {
      const eventId = getObjectId(req.params.eventId);
      if (!eventId) {
        return res.status(404).json({ error: "Event not found." });
      }

      const now = new Date();
      const event = await eventsCollection.findOne({
        _id: eventId,
        eventDate: { $gt: now },
      });
      if (!event) {
        return res.status(404).json({ error: "Event not found." });
      }

      await eventsCollection.updateOne(
        {
          _id: eventId,
          eventDate: { $gt: now },
          joinedUserIds: req.user.id,
        },
        { $pull: { joinedUserIds: req.user.id } },
      );
      const updatedEvent = await eventsCollection.findOne(
        { _id: eventId },
        { projection: { eventDate: 1, joinedUserIds: 1 } },
      );
      if (!updatedEvent) {
        return res.status(404).json({ error: "Event not found." });
      }
      if (updatedEvent.eventDate <= now) {
        return res
          .status(409)
          .json({ error: "This event has already passed." });
      }

      return res.json({
        success: true,
        isJoined: false,
        participantCount: updatedEvent.joinedUserIds?.length ?? 0,
      });
    },
  );

  router.post(
    "/:eventId/join",
    verifyOrigin,
    authenticate,
    async (req, res) => {
      const eventId = getObjectId(req.params.eventId);
      if (!eventId) {
        return res.status(404).json({ error: "Event not found." });
      }

      const now = new Date();
      const event = await eventsCollection.findOne({
        _id: eventId,
        eventDate: { $gt: now },
      });
      if (!event) {
        return res.status(404).json({ error: "Event not found." });
      }
      if (event.createdByUserId === req.user.id) {
        return res.status(409).json({
          error: "You created this event and are already its host.",
        });
      }

      await eventsCollection.updateOne(
        {
          _id: eventId,
          eventDate: { $gt: now },
          joinedUserIds: { $ne: req.user.id },
        },
        { $addToSet: { joinedUserIds: req.user.id } },
      );
      const updatedEvent = await eventsCollection.findOne(
        { _id: eventId },
        { projection: { eventDate: 1, joinedUserIds: 1 } },
      );
      if (!updatedEvent) {
        return res.status(404).json({ error: "Event not found." });
      }
      if (updatedEvent.eventDate <= now) {
        return res
          .status(409)
          .json({ error: "This event has already passed." });
      }

      return res.json({
        success: true,
        isJoined: true,
        participantCount: updatedEvent.joinedUserIds?.length ?? 0,
      });
    },
  );

  return router;
}
